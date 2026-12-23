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

//! Aggregate specifications resolved from logical expressions and the
//! capabilities derived from them.

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::error::ExecError;

#[derive(Debug, Clone)]
pub struct AggSpec {
    pub func: AggFunc,
    pub arg_expr: Option<Expr>,
    pub extra_arg: Option<Expr>,
    pub extra_type: DataType,
    pub filter_expr: Option<Expr>,
    pub order_by: Arc<[goose_ir::SortExpr]>,
    pub distinct: bool,
    pub ignore_nulls: bool,
    pub limit: Option<usize>,
    pub wide_decimal_sum: bool,
    pub input_type: DataType,
    pub output_type: DataType,
    pub name: String,
}

/// Derived execution and planning capabilities for an aggregate specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AggCapabilities {
    pub(crate) radix_stage_raw: bool,
    pub(crate) radix_stage_final: bool,
    pub(crate) unique_partial_direct_finalize: bool,
    pub(crate) needs_raw_spill: bool,
    pub(crate) spillable_partial_state: bool,
    pub(crate) streaming_partial_flush: bool,
    pub(crate) partial_accumulates_multiple_values: bool,
    pub(crate) order_insensitive_ordinal: bool,
    pub(crate) config_extra_arg: bool,
}

impl AggSpec {
    pub(crate) fn capabilities(&self) -> AggCapabilities {
        let core = !self.func.is_extended();
        let holistic = self.func.is_holistic();
        let spillable_partial_state =
            !self.distinct && (self.func != AggFunc::StddevSamp || self.input_type.is_numeric());
        AggCapabilities {
            radix_stage_raw: core
                || (self.func == AggFunc::StddevSampCentered
                    && self.input_type.is_integer()
                    && self.extra_arg.is_none()
                    && self.order_by.is_empty()),
            radix_stage_final: core || self.has_int_centered_stddev_state(),
            unique_partial_direct_finalize: !self.distinct && (core || self.func.uses_moments()),
            needs_raw_spill: holistic || self.distinct,
            spillable_partial_state,
            streaming_partial_flush: spillable_partial_state && !holistic,
            partial_accumulates_multiple_values: matches!(
                self.func,
                AggFunc::StringAgg
                    | AggFunc::ArrayAgg
                    | AggFunc::JsonObjectAgg
                    | AggFunc::ApproxCountDistinct
                    | AggFunc::ApproxPercentile
                    | AggFunc::ApproxQuantile
                    | AggFunc::ApproxQuantiles
                    | AggFunc::Mode
                    | AggFunc::PercentileDisc
            ),
            order_insensitive_ordinal: matches!(
                self.func,
                AggFunc::Count
                    | AggFunc::Min
                    | AggFunc::Max
                    | AggFunc::Sum
                    | AggFunc::Avg
                    | AggFunc::BoolAnd
                    | AggFunc::BoolOr
                    | AggFunc::ApproxCountDistinct
                    | AggFunc::ApproxPercentile
                    | AggFunc::ApproxQuantile
                    | AggFunc::ApproxQuantiles
                    | AggFunc::BitAndAgg
                    | AggFunc::BitOrAgg
                    | AggFunc::BitXorAgg
                    | AggFunc::Median
                    | AggFunc::PercentileCont
            ),
            config_extra_arg: holistic
                || matches!(
                    self.func,
                    AggFunc::ApproxCountDistinct
                        | AggFunc::ApproxPercentile
                        | AggFunc::ApproxQuantile
                        | AggFunc::ApproxQuantiles
                ),
        }
    }

    pub(in crate::operators::hash_agg) fn supports_radix_staging(
        &self,
        merging_partials: bool,
    ) -> bool {
        let caps = self.capabilities();
        if merging_partials {
            caps.radix_stage_final
        } else {
            caps.radix_stage_raw
        }
    }

    fn needs_wide_sum(func: AggFunc, input: &DataType) -> bool {
        func == AggFunc::Sum && matches!(input, DataType::Decimal(p, _) if *p > 18)
    }

    /// Once values have been deduplicated, replay uses ordinary aggregate state.
    pub(in crate::operators::hash_agg) fn after_dedup(&self) -> Self {
        Self {
            distinct: false,
            wide_decimal_sum: Self::needs_wide_sum(self.func, &self.input_type),
            ..self.clone()
        }
    }

    /// Sort keys that determine this aggregate's result. Other aggregates ignore ORDER BY.
    pub(in crate::operators::hash_agg) fn ordering(&self) -> &[goose_ir::SortExpr] {
        if self.func.accepts_order_by() {
            &self.order_by
        } else {
            &[]
        }
    }

    fn unwrap_aggregate(expr: &Expr) -> exn::Result<(&Expr, String), ExecError> {
        let name = expr.output_name();
        let Expr::Aggregate {
            func,
            args,
            order_by,
            ..
        } = expr
        else {
            exn::bail!(ExecError::internal(format!(
                "Expected Aggregate expr, got {expr}"
            )));
        };
        if !func.valid_ordered_set(args, order_by) {
            exn::bail!(ExecError::invalid_sql(format!(
                "{func} requires a single WITHIN GROUP order key"
            )));
        }
        Ok((expr, name))
    }

    pub fn from_expr(expr: &Expr, input_schema: &Schema) -> exn::Result<Self, ExecError> {
        let (inner, name) = Self::unwrap_aggregate(expr)?;
        let Expr::Aggregate {
            func,
            args,
            distinct,
            ignore_nulls,
            limit,
            order_by,
            filter,
            ..
        } = inner
        else {
            unreachable!()
        };
        let arg_expr = args.first().cloned();
        let input_type = match &arg_expr {
            Some(a) => a.data_type(input_schema).map_err(ExecError::from)?,
            None => DataType::Int64,
        };
        let extra_arg = args.get(1).cloned();
        if *func == AggFunc::ApproxCountDistinct {
            Self::validate_approx_error(extra_arg.as_ref())?;
        }
        if matches!(
            func,
            AggFunc::PercentileCont
                | AggFunc::PercentileDisc
                | AggFunc::ApproxPercentile
                | AggFunc::ApproxQuantile
        ) {
            Self::validate_quantile(extra_arg.as_ref(), *func)?;
        }
        if *func == AggFunc::ApproxQuantiles {
            Self::validate_quantiles(extra_arg.as_ref())?;
        }
        let limit = match limit {
            Some(0) => exn::bail!(ExecError::invalid_sql("ARRAY_AGG LIMIT must be positive")),
            Some(n) => Some(usize::try_from(*n).unwrap_or(usize::MAX)),
            None => None,
        };
        let extra_type = extra_arg
            .as_ref()
            .map(|arg| arg.data_type(input_schema))
            .transpose()
            .map_err(ExecError::from)?
            .unwrap_or(DataType::Null);
        let output_type = inner.data_type(input_schema).map_err(ExecError::from)?;
        // Deduplicated argument tuples have one sort position only when every key is an argument.
        if *distinct
            && func.accepts_order_by()
            && order_by.iter().any(|sort| !args.contains(&sort.expr))
        {
            exn::bail!(ExecError::invalid_sql(format!(
                "{func} with DISTINCT requires every ORDER BY expression to be an aggregate argument"
            )));
        }
        Ok(Self {
            func: *func,
            arg_expr,
            extra_arg,
            extra_type,
            filter_expr: filter.as_deref().cloned(),
            order_by: order_by.clone().into(),
            distinct: *distinct,
            ignore_nulls: *ignore_nulls,
            limit,
            wide_decimal_sum: !*distinct && Self::needs_wide_sum(*func, &input_type),
            input_type,
            output_type,
            name,
        })
    }

    pub fn from_final_expr(
        expr: &Expr,
        input_schema: &Schema,
        col: usize,
        output_type: DataType,
    ) -> exn::Result<Self, ExecError> {
        let (inner, name) = Self::unwrap_aggregate(expr)?;
        let Expr::Aggregate {
            func,
            args,
            distinct,
            ignore_nulls,
            limit,
            order_by,
            ..
        } = inner
        else {
            unreachable!()
        };
        let col_dt = |off: usize| input_schema.fields.get(col + off).map(|f| &f.data_type);
        let in_dt = col_dt(0).cloned().unwrap_or_else(|| output_type.clone());
        let wide_decimal_sum = *func == AggFunc::Sum
            && matches!(output_type, DataType::Decimal(..))
            && in_dt == DataType::Int64;
        if wide_decimal_sum
            && (col_dt(1) != Some(&output_type) || col_dt(2) != Some(&DataType::Decimal(38, 0)))
        {
            exn::bail!(ExecError::invalid_sql(
                "Invalid wide decimal SUM partial state"
            ));
        }
        let extra_type = if order_by.is_empty() && func.partial_width() == 2 {
            col_dt(1)
                .cloned()
                .ok_or_else(|| ExecError::invalid_sql("Missing aggregate partial state"))?
        } else {
            DataType::Null
        };
        let extra_arg = match func {
            AggFunc::PercentileDisc => args.get(1).cloned(),
            AggFunc::ApproxCountDistinct => {
                Self::validate_approx_error(args.get(1))?;
                args.get(1).cloned()
            }
            AggFunc::ApproxPercentile | AggFunc::ApproxQuantile => {
                Self::validate_quantile(args.get(1), *func)?;
                args.get(1).cloned()
            }
            AggFunc::ApproxQuantiles => {
                Self::validate_quantiles(args.get(1))?;
                args.get(1).cloned()
            }
            _ => None,
        };
        let limit = match limit {
            Some(0) => exn::bail!(ExecError::invalid_sql("ARRAY_AGG LIMIT must be positive")),
            Some(n) => Some(usize::try_from(*n).unwrap_or(usize::MAX)),
            None => None,
        };
        let spec = Self {
            func: *func,
            arg_expr: args.first().cloned(),
            extra_arg,
            extra_type,
            filter_expr: None,
            order_by: order_by.clone().into(),
            distinct: *distinct,
            ignore_nulls: *ignore_nulls,
            limit,
            wide_decimal_sum,
            input_type: if wide_decimal_sum {
                output_type.clone()
            } else {
                in_dt
            },
            output_type,
            name,
        };
        if spec.has_signed_sum_state()
            && (col_dt(0) != Some(&DataType::Int64) || col_dt(1) != Some(&DataType::Int64))
        {
            exn::bail!(ExecError::invalid_sql("Invalid signed SUM partial state"));
        }
        if spec.has_int_avg_state()
            && (col_dt(0) != Some(&DataType::Int64)
                || col_dt(1) != Some(&DataType::Int64)
                || col_dt(2) != Some(&DataType::Int64))
        {
            exn::bail!(ExecError::invalid_sql("Invalid integer AVG partial state"));
        }
        if spec.has_int_centered_stddev_state()
            && (col_dt(0) != Some(&DataType::Int64)
                || col_dt(1) != Some(&DataType::Int64)
                || col_dt(2) != Some(&DataType::Float64)
                || col_dt(3) != Some(&DataType::Float64))
        {
            exn::bail!(ExecError::invalid_sql(
                "Invalid centered integer STDDEV partial state"
            ));
        }
        Ok(spec)
    }

    fn validate_approx_error(error: Option<&Expr>) -> exn::Result<(), ExecError> {
        if error.is_some_and(|expr| {
            !matches!(
                expr,
                Expr::Literal(ScalarValue::Float64(error))
                    if goose_function::aggr::approx_distinct_precision(*error).is_some()
            )
        }) {
            exn::bail!(ExecError::invalid_sql(
                "Approximate distinct error must be a numeric constant between 0.0040625 and 0.26"
            ));
        }
        Ok(())
    }

    pub(in crate::operators::hash_agg) fn hll_precision(&self) -> u8 {
        match &self.extra_arg {
            Some(Expr::Literal(ScalarValue::Float64(error))) => {
                goose_function::aggr::approx_distinct_precision(*error)
                    .expect("approximate distinct error was validated")
            }
            _ => 12,
        }
    }

    fn validate_quantile(expr: Option<&Expr>, func: AggFunc) -> exn::Result<(), ExecError> {
        if !matches!(
            expr,
            Some(Expr::Literal(ScalarValue::Null(DataType::Float64)))
        ) && !matches!(expr, Some(Expr::Literal(ScalarValue::Float64(q)))
            if q.is_finite() && (0.0..=1.0).contains(q))
        {
            exn::bail!(ExecError::invalid_sql(format!(
                "{func} requires a finite quantile between 0 and 1"
            )));
        }
        Ok(())
    }

    fn validate_quantiles(expr: Option<&Expr>) -> exn::Result<(), ExecError> {
        match expr {
            Some(Expr::Literal(ScalarValue::Null(_))) => Ok(()),
            Some(Expr::Literal(ScalarValue::Variant(v))) => {
                let goose_ir::VariantRef::Array(items) = v.as_ref() else {
                    exn::bail!(ExecError::invalid_sql(
                        "APPROX_QUANTILES requires a constant array of finite quantiles between 0 and 1"
                    ));
                };
                for elem in items.iter() {
                    let q = match elem {
                        goose_ir::VariantRef::Int(n) => n as f64,
                        goose_ir::VariantRef::UInt(n) => n as f64,
                        goose_ir::VariantRef::Float(f) => f,
                        goose_ir::VariantRef::Decimal(val, s) => {
                            (val as f64) / 10f64.powi(i32::from(s))
                        }
                        _ => exn::bail!(ExecError::invalid_sql(
                            "APPROX_QUANTILES requires a constant array of finite quantiles between 0 and 1"
                        )),
                    };
                    if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                        exn::bail!(ExecError::invalid_sql(
                            "APPROX_QUANTILES requires a constant array of finite quantiles between 0 and 1"
                        ));
                    }
                }
                Ok(())
            }
            _ => exn::bail!(ExecError::invalid_sql(
                "APPROX_QUANTILES requires a constant array of finite quantiles between 0 and 1"
            )),
        }
    }

    pub(crate) fn quantile(&self) -> Option<f64> {
        match &self.extra_arg {
            Some(Expr::Literal(ScalarValue::Float64(q))) => Some(*q),
            _ if self.func == AggFunc::Median => Some(0.5),
            _ => None,
        }
    }

    pub(in crate::operators::hash_agg) fn quantiles(&self) -> Option<Vec<f64>> {
        match self.func {
            AggFunc::ApproxPercentile => self.quantile().map(|q| vec![q]),
            AggFunc::ApproxQuantiles => match &self.extra_arg {
                Some(Expr::Literal(ScalarValue::Variant(v))) => {
                    let goose_ir::VariantRef::Array(items) = v.as_ref() else {
                        return None;
                    };
                    let mut out = Vec::with_capacity(items.len());
                    for elem in items.iter() {
                        let q = match elem {
                            goose_ir::VariantRef::Int(n) => n as f64,
                            goose_ir::VariantRef::UInt(n) => n as f64,
                            goose_ir::VariantRef::Float(f) => f,
                            goose_ir::VariantRef::Decimal(val, s) => {
                                (val as f64) / 10f64.powi(i32::from(s))
                            }
                            _ => return None,
                        };
                        out.push(q);
                    }
                    Some(out)
                }
                _ => None,
            },
            _ => None,
        }
    }

    pub(super) fn is_int_avg_input(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
        )
    }

    pub fn has_int_avg_state(&self) -> bool {
        self.func == AggFunc::Avg && !self.distinct && Self::is_int_avg_input(&self.input_type)
    }

    pub fn has_int_centered_stddev_state(&self) -> bool {
        self.func == AggFunc::StddevSampCentered
            && !self.distinct
            && self.order_by.is_empty()
            && Self::is_int_avg_input(&self.input_type)
    }

    pub(crate) fn has_signed_sum_state(&self) -> bool {
        self.func == AggFunc::Sum
            && !self.distinct
            && matches!(self.output_type, DataType::Int32 | DataType::Int64)
    }
}
