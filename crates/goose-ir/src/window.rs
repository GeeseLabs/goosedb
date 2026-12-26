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

use std::hash::Hash;
use std::hash::Hasher;

use crate::AggFunc;
use crate::DataType;
use crate::Expr;
use crate::Field;
use crate::IrError;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::decimal;
use crate::display::CteLabels;
use crate::expr::sum_output_type;
use crate::types::OrderedF64;

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum WindowFunc {
    RowNumber,
    Rank,
    DenseRank,
    Ntile,
    PercentRank,
    CumeDist,
    Sum,
    Avg,
    Min,
    Max,
    Count,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    NthValue,
    StddevSamp,
    SkewnessSamp,
    SkewnessPop,
    KurtosisSamp,
    KurtosisPop,
}

impl WindowFunc {
    pub fn is_offset(self) -> bool {
        matches!(self, Self::Lag | Self::Lead)
    }

    pub fn is_value(self) -> bool {
        self.is_offset() || matches!(self, Self::FirstValue | Self::LastValue | Self::NthValue)
    }

    pub fn supports_null_treatment(self) -> bool {
        self.is_value()
    }

    pub fn is_rank(self) -> bool {
        matches!(self, Self::RowNumber | Self::Rank | Self::DenseRank)
    }

    pub fn is_distribution(self) -> bool {
        matches!(self, Self::PercentRank | Self::CumeDist)
    }

    pub fn aggregate(self) -> Option<AggFunc> {
        Some(match self {
            Self::RowNumber
            | Self::Rank
            | Self::DenseRank
            | Self::Ntile
            | Self::PercentRank
            | Self::CumeDist
            | Self::Lag
            | Self::Lead
            | Self::FirstValue
            | Self::LastValue
            | Self::NthValue => return None,
            Self::Sum => AggFunc::Sum,
            Self::Avg => AggFunc::Avg,
            Self::StddevSamp => AggFunc::StddevSampCentered,
            Self::SkewnessSamp => AggFunc::SkewnessSamp,
            Self::SkewnessPop => AggFunc::SkewnessPop,
            Self::KurtosisSamp => AggFunc::KurtosisSamp,
            Self::KurtosisPop => AggFunc::KurtosisPop,
            Self::Min => AggFunc::Min,
            Self::Max => AggFunc::Max,
            Self::Count => AggFunc::Count,
        })
    }
}
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum RangeOffset {
    Exact(i128, i8),
    Float(OrderedF64),
    Interval { months: i64, micros: i64 },
}

impl RangeOffset {
    pub fn new(value: &ScalarValue) -> Result<Self, IrError> {
        let offset = match value {
            ScalarValue::Float32(f) => Self::Float(OrderedF64(f64::from(*f))),
            ScalarValue::Float64(f) => Self::Float(OrderedF64(*f)),
            _ => {
                let (n, scale) = decimal::coefficient(value)
                    .ok_or_else(|| IrError::invalid_sql("RANGE offset must be numeric"))?;
                Self::Exact(n, scale)
            }
        };
        offset.validate()?;
        Ok(offset)
    }

    pub fn interval(months: i64, micros: i64) -> Result<Self, IrError> {
        let offset = Self::Interval { months, micros };
        offset.validate()?;
        Ok(offset)
    }

    fn is_interval(self) -> bool {
        matches!(self, Self::Interval { .. })
    }

    pub fn validate(self) -> Result<(), IrError> {
        match self {
            Self::Exact(n, s) if n >= 0 && decimal::check_unbounded(n, s).is_ok() => Ok(()),
            Self::Float(OrderedF64(f)) if f.is_finite() && f >= 0.0 => Ok(()),
            Self::Interval { months, micros } if months >= 0 && micros >= 0 => Ok(()),
            _ => Err(IrError::invalid_sql(
                "RANGE offset must be finite and nonnegative",
            )),
        }
    }

    pub fn scalar(self) -> ScalarValue {
        match self {
            Self::Exact(n, s) => ScalarValue::Decimal128(n, 38, s),
            Self::Float(f) => ScalarValue::Float64(f.0),
            Self::Interval { months, micros } => {
                ScalarValue::Utf8(format!("{months} months {micros} microseconds"))
            }
        }
    }
}

impl std::fmt::Display for RangeOffset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Interval { months, micros } => {
                write!(f, "INTERVAL '{months} months {micros} microseconds'")
            }
            other => write!(f, "{}", other.scalar()),
        }
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum FrameBound<O> {
    UnboundedPreceding,
    Preceding(O),
    CurrentRow,
    Following(O),
    UnboundedFollowing,
}

impl<O: Copy> FrameBound<O> {
    pub fn offset(self) -> Option<O> {
        match self {
            Self::Preceding(n) | Self::Following(n) => Some(n),
            _ => None,
        }
    }

    pub fn is_preceding(self) -> bool {
        matches!(self, Self::Preceding(_))
    }

    fn is_prefix_end(self) -> bool {
        matches!(self, Self::CurrentRow | Self::Preceding(_))
    }

    fn is_backward_start(self) -> bool {
        matches!(self, Self::UnboundedPreceding | Self::Preceding(_))
    }
}

fn valid_frame_endpoints<O>(start: FrameBound<O>, end: FrameBound<O>) -> bool {
    !matches!(
        (start, end),
        (FrameBound::UnboundedFollowing, _)
            | (_, FrameBound::UnboundedPreceding)
            | (
                FrameBound::Following(_),
                FrameBound::CurrentRow | FrameBound::Preceding(_)
            )
            | (FrameBound::CurrentRow, FrameBound::Preceding(_))
    )
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum WindowFrame {
    Rows {
        start: FrameBound<u64>,
        end: FrameBound<u64>,
    },
    Range {
        start: FrameBound<RangeOffset>,
        end: FrameBound<RangeOffset>,
    },
}

impl WindowFrame {
    pub fn is_range(self) -> bool {
        matches!(self, Self::Range { .. })
    }

    pub fn has_range_offset(&self) -> bool {
        matches!(
            self,
            Self::Range { start, end } if start.offset().is_some() || end.offset().is_some()
        )
    }

    pub fn is_unbounded_start(&self) -> bool {
        matches!(
            self,
            Self::Rows {
                start: FrameBound::UnboundedPreceding,
                ..
            } | Self::Range {
                start: FrameBound::UnboundedPreceding,
                ..
            }
        )
    }

    pub fn is_whole_partition(&self) -> bool {
        matches!(
            self,
            Self::Rows {
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::UnboundedFollowing,
            } | Self::Range {
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::UnboundedFollowing,
            }
        )
    }

    fn has_prefix_end(self) -> bool {
        match self {
            Self::Rows { end, .. } => end.is_prefix_end(),
            Self::Range { end, .. } => end.is_prefix_end(),
        }
    }

    fn has_backward_start(self) -> bool {
        match self {
            Self::Rows { start, .. } => start.is_backward_start(),
            Self::Range { start, .. } => start.is_backward_start(),
        }
    }

    pub fn validate_order(&self, order: &[SortExpr], schema: &Schema) -> Result<(), IrError> {
        self.validate()?;
        let Self::Range { start, end } = *self else {
            return Ok(());
        };
        if start.offset().is_none() && end.offset().is_none() {
            return Ok(());
        }
        let mut has_numeric = false;
        let mut has_interval = false;
        for bound in [start, end] {
            if let Some(offset) = bound.offset() {
                if offset.is_interval() {
                    has_interval = true;
                } else {
                    has_numeric = true;
                }
            }
        }
        if has_numeric && has_interval {
            return Err(IrError::invalid_sql(
                "RANGE frame cannot mix numeric and interval offsets",
            ));
        }
        if has_interval {
            if !matches!(
                order,
                [key] if matches!(
                    key.expr.data_type(schema)?,
                    DataType::Date32 | DataType::TimestampMicros | DataType::Null
                )
            ) {
                return Err(IrError::invalid_sql(
                    "Interval RANGE offset requires exactly one DATE or TIMESTAMP ORDER BY expression",
                ));
            }
        } else if !matches!(order, [key] if key.expr.data_type(schema)?.is_numeric()) {
            return Err(IrError::invalid_sql(
                "RANGE offset requires exactly one numeric ORDER BY expression",
            ));
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), IrError> {
        let valid = match *self {
            Self::Rows { start, end } => valid_frame_endpoints(start, end),
            Self::Range { start, end } => {
                for bound in [start, end] {
                    if let Some(offset) = bound.offset() {
                        offset.validate()?;
                    }
                }
                valid_frame_endpoints(start, end)
            }
        };
        if !valid {
            return Err(IrError::invalid_sql("Invalid window frame endpoints"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct WindowExpr {
    pub func: WindowFunc,
    pub args: Vec<Expr>,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<SortExpr>,
    pub frame: Option<WindowFrame>,
    pub filter: Option<Box<Expr>>,
    pub ignore_nulls: bool,
    pub data_type: DataType,
}

impl PartialEq for WindowExpr {
    fn eq(&self, other: &Self) -> bool {
        self.func == other.func
            && self.args == other.args
            && self.partition_by == other.partition_by
            && self.order_by == other.order_by
            && self.frame == other.frame
            && self.filter == other.filter
            && self.ignore_nulls == other.ignore_nulls
    }
}

impl Eq for WindowExpr {}

impl Hash for WindowExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.func.hash(state);
        self.args.hash(state);
        self.partition_by.hash(state);
        self.order_by.hash(state);
        self.frame.hash(state);
        self.filter.hash(state);
        self.ignore_nulls.hash(state);
    }
}

impl WindowExpr {
    pub fn get_type(&self) -> DataType {
        if self.data_type != DataType::Null {
            return self.data_type.clone();
        }
        match self.func {
            WindowFunc::RowNumber
            | WindowFunc::Rank
            | WindowFunc::DenseRank
            | WindowFunc::Ntile
            | WindowFunc::Count => DataType::Int64,
            WindowFunc::StddevSamp
            | WindowFunc::SkewnessSamp
            | WindowFunc::SkewnessPop
            | WindowFunc::KurtosisSamp
            | WindowFunc::KurtosisPop
            | WindowFunc::Avg
            | WindowFunc::PercentRank
            | WindowFunc::CumeDist => DataType::Float64,
            WindowFunc::Sum => self
                .args
                .first()
                .map(Expr::get_type)
                .map_or(DataType::Null, sum_output_type),
            WindowFunc::Min
            | WindowFunc::Max
            | WindowFunc::Lag
            | WindowFunc::Lead
            | WindowFunc::FirstValue
            | WindowFunc::LastValue
            | WindowFunc::NthValue => self
                .args
                .first()
                .map(Expr::get_type)
                .unwrap_or(DataType::Null),
        }
    }
    /// A shared bound must retain every row admitted by any ranking function.
    /// RANGE aggregates also require every peer of the final retained row.
    pub fn prefix_function<'a>(windows: impl IntoIterator<Item = &'a Self>) -> Option<WindowFunc> {
        let mut rank = None;
        let mut peers = false;
        for w in windows {
            if w.frame.is_some_and(|f| !f.has_prefix_end()) {
                return None;
            }
            match w.func {
                WindowFunc::Ntile | WindowFunc::PercentRank | WindowFunc::CumeDist => return None,
                WindowFunc::Lag if w.args.get(1).is_none_or(|offset|
                    matches!(offset, Expr::Literal(value) if value.as_integer().is_some_and(|n| n >= 0))
                ) => {}
                WindowFunc::FirstValue
                    if w.frame.is_none_or(|f| f.has_backward_start()) =>
                {
                    peers |= w.ignore_nulls && w.frame.is_none_or(WindowFrame::is_range);
                }
                f if f.is_value() => return None,
                WindowFunc::DenseRank => rank = Some(WindowFunc::DenseRank),
                WindowFunc::Rank if rank != Some(WindowFunc::DenseRank) => {
                    rank = Some(WindowFunc::Rank)
                }
                WindowFunc::RowNumber if rank.is_none() => rank = Some(WindowFunc::RowNumber),
                f if f.aggregate().is_some() => {
                    peers |= w.frame.is_none_or(WindowFrame::is_range);
                }
                _ => {}
            }
        }
        rank.map(|r| {
            if peers && r != WindowFunc::DenseRank {
                WindowFunc::Rank
            } else {
                r
            }
        })
    }
    pub fn supports_prefix(windows: &[Self]) -> bool {
        Self::prefix_function(windows).is_some()
    }
    pub fn stage_schema(
        windows: &[Self],
        names: &[impl AsRef<str>],
        limit: Option<usize>,
        input: &Schema,
    ) -> Result<Schema, IrError> {
        let first = windows
            .first()
            .ok_or_else(|| IrError::invalid_plan("Empty window stage"))?;
        if windows.len() != names.len() {
            return Err(IrError::invalid_plan(format!(
                "Window stage name count mismatch: {} windows, {} names",
                windows.len(),
                names.len()
            )));
        }
        if limit.is_some() && !Self::supports_prefix(windows) {
            return Err(IrError::invalid_plan(
                "Partitioned Top-N requires ranking and prefix frames",
            ));
        }
        let mut schema = input.clone();
        for (w, name) in windows.iter().zip(names) {
            let name = name.as_ref();
            if w.partition_by != first.partition_by || w.order_by != first.order_by {
                return Err(IrError::invalid_plan(
                    "Window stage requires identical partition and sort keys",
                ));
            }
            if schema.index_of(name).is_some() {
                return Err(IrError::invalid_plan(format!(
                    "Duplicate window output {name}"
                )));
            }
            schema.fields.push(w.field(name, input)?);
        }
        Ok(schema)
    }
    pub fn expressions(&self) -> impl Iterator<Item = &Expr> {
        self.args
            .iter()
            .chain(&self.partition_by)
            .chain(self.order_by.iter().map(|s| &s.expr))
            .chain(self.filter.as_deref())
    }
    /// Whether this window expression can share a [`crate::LogicalPlan::Window`] stage (or
    /// deduplicate identical window calls) with peer window expressions on the same `PARTITION BY`
    /// and `ORDER BY` specification.
    pub fn can_share_stage(&self) -> bool {
        // All current window functions are deterministic given their inputs.
        // Require new functions to declare whether they can share evaluation.
        match self.func {
            WindowFunc::RowNumber
            | WindowFunc::Rank
            | WindowFunc::DenseRank
            | WindowFunc::Ntile
            | WindowFunc::PercentRank
            | WindowFunc::CumeDist
            | WindowFunc::Sum
            | WindowFunc::Avg
            | WindowFunc::Min
            | WindowFunc::Max
            | WindowFunc::Count
            | WindowFunc::Lag
            | WindowFunc::Lead
            | WindowFunc::FirstValue
            | WindowFunc::LastValue
            | WindowFunc::NthValue
            | WindowFunc::StddevSamp
            | WindowFunc::SkewnessSamp
            | WindowFunc::SkewnessPop
            | WindowFunc::KurtosisSamp
            | WindowFunc::KurtosisPop => self
                .expressions()
                .all(|expr| expr.intrinsic_properties().can_cse()),
        }
    }
    pub fn expressions_mut(&mut self) -> impl Iterator<Item = &mut Expr> {
        self.args
            .iter_mut()
            .chain(&mut self.partition_by)
            .chain(self.order_by.iter_mut().map(|s| &mut s.expr))
            .chain(self.filter.as_deref_mut())
    }
    pub fn field(&self, name: impl Into<String>, schema: &Schema) -> Result<Field, IrError> {
        if let Some(frame) = self.frame {
            frame.validate_order(&self.order_by, schema)?;
        }
        for key in &self.partition_by {
            key.data_type(schema)?;
        }
        for key in &self.order_by {
            key.expr.data_type(schema)?;
        }
        if self.ignore_nulls && !self.func.supports_null_treatment() {
            return Err(IrError::invalid_sql(format!(
                "IGNORE NULLS is not supported for {:?}",
                self.func
            )));
        }
        if let Some(filter) = &self.filter
            && (self.func.aggregate().is_none() || filter.data_type(schema)? != DataType::Boolean)
        {
            return Err(IrError::invalid_sql(
                "Window FILTER requires a Boolean predicate and aggregate",
            ));
        }
        if self.func == WindowFunc::Ntile {
            if self.args.len() != 1 {
                return Err(IrError::invalid_sql(
                    "Invalid argument count for Ntile".to_owned(),
                ));
            }
            self.args[0].data_type(schema)?;
            return Ok(Field::new(name, DataType::Int64, true));
        }
        if self.func.is_distribution() {
            if !self.args.is_empty() {
                return Err(IrError::invalid_sql(format!(
                    "Invalid argument count for {:?}",
                    self.func
                )));
            }
            return Ok(Field::new(name, DataType::Float64, false));
        }
        if self.func.is_value() {
            let valid = if self.func.is_offset() {
                (1..=3).contains(&self.args.len())
            } else if self.func == WindowFunc::NthValue {
                self.args.len() == 2
            } else {
                self.args.len() == 1
            };
            if !valid {
                return Err(IrError::invalid_sql(format!(
                    "Invalid argument count for {:?}",
                    self.func
                )));
            }
            let dt = self.args[0].data_type(schema)?;
            for arg in self.args.iter().skip(1) {
                arg.data_type(schema)?;
            }
            return Ok(Field::new(name, dt, true));
        }
        let arg = match self.args.as_slice() {
            [] if self.func.aggregate().is_none() || self.func == WindowFunc::Count => None,
            [arg] if self.func.aggregate().is_some() => Some(arg.data_type(schema)?),
            _ => {
                return Err(IrError::invalid_sql(format!(
                    "Invalid argument count for {:?}",
                    self.func
                )));
            }
        };
        let dt = match (self.func, arg) {
            (WindowFunc::Sum, Some(dt)) if dt.is_numeric() || dt == DataType::Null => {
                sum_output_type(dt)
            }
            (
                WindowFunc::Avg
                | WindowFunc::StddevSamp
                | WindowFunc::SkewnessSamp
                | WindowFunc::SkewnessPop
                | WindowFunc::KurtosisSamp
                | WindowFunc::KurtosisPop,
                Some(dt),
            ) if dt.is_numeric() || dt == DataType::Null => DataType::Float64,
            (WindowFunc::Min | WindowFunc::Max, Some(dt)) => dt,
            (
                WindowFunc::RowNumber
                | WindowFunc::Rank
                | WindowFunc::DenseRank
                | WindowFunc::Count,
                _,
            ) => DataType::Int64,
            (func, arg) => {
                return Err(IrError::type_mismatch(format!(
                    "Unsupported window argument {arg:?} for {func:?}"
                )));
            }
        };
        Ok(Field::new(
            name,
            dt,
            self.func.aggregate().is_some() && self.func != WindowFunc::Count,
        ))
    }
}

impl<O: std::fmt::Display> std::fmt::Display for FrameBound<O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CurrentRow => f.write_str("CURRENT ROW"),
            Self::UnboundedPreceding => f.write_str("UNBOUNDED PRECEDING"),
            Self::UnboundedFollowing => f.write_str("UNBOUNDED FOLLOWING"),
            Self::Preceding(n) => write!(f, "{n} PRECEDING"),
            Self::Following(n) => write!(f, "{n} FOLLOWING"),
        }
    }
}
impl std::fmt::Display for WindowExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.fmt_with_labels(f, &CteLabels::default())
    }
}

impl WindowExpr {
    pub(crate) fn fmt_with_labels(
        &self,
        f: &mut std::fmt::Formatter<'_>,
        labels: &CteLabels,
    ) -> std::fmt::Result {
        let func = match self.func {
            WindowFunc::RowNumber => "ROW_NUMBER",
            WindowFunc::Rank => "RANK",
            WindowFunc::DenseRank => "DENSE_RANK",
            WindowFunc::Ntile => "NTILE",
            WindowFunc::PercentRank => "PERCENT_RANK",
            WindowFunc::CumeDist => "CUME_DIST",
            WindowFunc::Sum => "SUM",
            WindowFunc::Avg => "AVG",
            WindowFunc::StddevSamp => "STDDEV_SAMP",
            WindowFunc::SkewnessSamp => "SKEWNESS_SAMP",
            WindowFunc::SkewnessPop => "SKEWNESS_POP",
            WindowFunc::KurtosisSamp => "KURTOSIS_SAMP",
            WindowFunc::KurtosisPop => "KURTOSIS_POP",
            WindowFunc::Min => "MIN",
            WindowFunc::Max => "MAX",
            WindowFunc::Count => "COUNT",
            WindowFunc::Lag => "LAG",
            WindowFunc::Lead => "LEAD",
            WindowFunc::FirstValue => "FIRST_VALUE",
            WindowFunc::LastValue => "LAST_VALUE",
            WindowFunc::NthValue => "NTH_VALUE",
        };
        let args = if self.func == WindowFunc::Count && self.args.is_empty() {
            "*".to_owned()
        } else {
            labels.list(&self.args)
        };
        let mut clauses = Vec::new();
        if !self.partition_by.is_empty() {
            clauses.push(format!("PARTITION BY {}", labels.list(&self.partition_by)));
        }
        if !self.order_by.is_empty() {
            clauses.push(format!("ORDER BY {}", labels.sort(&self.order_by)));
        }
        if let Some(frame) = self.frame {
            match frame {
                WindowFrame::Rows { start, end } => {
                    clauses.push(format!("ROWS BETWEEN {start} AND {end}"));
                }
                WindowFrame::Range { start, end } => {
                    clauses.push(format!("RANGE BETWEEN {start} AND {end}"));
                }
            }
        }
        write!(f, "{func}({args})")?;
        if self.ignore_nulls {
            f.write_str(" IGNORE NULLS")?;
        }
        if let Some(predicate) = &self.filter {
            write!(f, " FILTER (WHERE {})", labels.expr(predicate))?;
        }
        write!(f, " OVER ({})", clauses.join(" "))
    }
}
