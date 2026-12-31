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

//! Type checking for window function expressions.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::UntypedWindowExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;

use crate::check::check_aggregate_filter;
use crate::check::coerce_to;
use crate::check::common_super_type;
use crate::check::type_check;
use crate::error::FunctionError;
use crate::registry::FuncRegistry;

// The decimal accumulator sums exactly before the final division. Precision 20
// holds every signed and unsigned integer accepted by AVG.
fn widen_integer_average(args: &mut [Expr]) {
    if let [arg] = args
        && arg.get_type().is_integer()
    {
        *arg = coerce_to(arg.clone(), &DataType::Decimal(20, 0));
    }
}

fn coerce_positive_window_int(
    arg: &mut Expr,
    reg: &FuncRegistry,
    non_positive_msg: &str,
) -> exn::Result<(), FunctionError> {
    *arg = coerce_to(arg.clone(), &DataType::Int64);
    if matches!(reg.eval_constant_expr(arg), Some(ScalarValue::Int64(n)) if n <= 0) {
        exn::bail!(FunctionError::invalid_sql(non_positive_msg));
    }
    Ok(())
}

/// Type-checks a phase-1 [`UntypedWindowExpr`] against `schema`, returning a fully-typed
/// [`WindowExpr`] with explicit casts and resolved `data_type`.
pub fn type_check_window(
    mut w: UntypedWindowExpr,
    schema: &Schema,
) -> exn::Result<WindowExpr, FunctionError> {
    let reg = FuncRegistry::get();
    let mut args = Vec::with_capacity(w.args.len());
    for a in std::mem::take(&mut w.args) {
        args.push(type_check(a, schema)?);
    }
    if w.func == WindowFunc::Avg {
        widen_integer_average(&mut args);
    }
    let mut partition_by = Vec::with_capacity(w.partition_by.len());
    for p in std::mem::take(&mut w.partition_by) {
        partition_by.push(type_check(p, schema)?);
    }
    let mut order_by = Vec::with_capacity(w.order_by.len());
    for s in std::mem::take(&mut w.order_by) {
        order_by.push(SortExpr::new(
            type_check(s.expr, schema)?,
            s.asc,
            s.nulls_first,
        ));
    }
    if let Some(frame) = w.frame {
        frame
            .validate_order(&order_by, schema)
            .map_err(FunctionError::from_ir)?;
    }
    if w.ignore_nulls && !w.func.supports_null_treatment() {
        exn::bail!(FunctionError::invalid_sql(format!(
            "IGNORE NULLS is not supported for {:?}",
            w.func
        )));
    }
    if w.func.is_offset() {
        if let Some(offset) = args.get_mut(1) {
            *offset = coerce_to(offset.clone(), &DataType::Int64);
            if matches!(reg.eval_constant_expr(offset), Some(ScalarValue::Int64(n)) if n < 0) {
                exn::bail!(FunctionError::invalid_sql(
                    "Window offset must be non-negative"
                ));
            }
        }
        if args.len() == 3 {
            let dt = common_super_type(
                [args[0].get_type(), args[2].get_type()],
                "window value and default",
            )?;
            args[0] = coerce_to(args[0].clone(), &dt);
            args[2] = coerce_to(args[2].clone(), &dt);
        }
    }
    let filter = w
        .filter
        .take()
        .map(|expr| {
            if w.func.aggregate().is_none() {
                exn::bail!(FunctionError::invalid_sql(
                    "FILTER is only supported on aggregate window functions"
                ));
            }
            check_aggregate_filter(None, *expr, schema)
        })
        .transpose()?;
    let arg_types: Vec<DataType> = args.iter().map(Expr::get_type).collect();
    let desc = reg.window(w.func).ok_or_else(|| {
        FunctionError::invalid_sql(format!("Unsupported window function {:?}", w.func))
    })?;
    // Single source of truth for arity and NTILE/NTH_VALUE integer-type validation.
    let data_type = desc.resolve_return_type(&arg_types)?;
    match w.func {
        WindowFunc::Ntile => {
            coerce_positive_window_int(&mut args[0], reg, "NTILE bucket count must be positive")?;
        }
        WindowFunc::NthValue => {
            coerce_positive_window_int(&mut args[1], reg, "NTH_VALUE index must be positive")?;
        }
        _ => {}
    }
    Ok(WindowExpr {
        func: w.func,
        args,
        partition_by,
        order_by,
        frame: w.frame,
        filter,
        ignore_nulls: w.ignore_nulls,
        data_type,
    })
}
