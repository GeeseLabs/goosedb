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

//! Type checking and argument coercion for scalar function invocations.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;

use crate::check::InputSite;
use crate::check::coerce_in_place;
use crate::check::coerce_to;
use crate::check::common_super_type;
use crate::common_type::common_type;
use crate::error::FunctionError;
use crate::registry::ArgumentType;
use crate::registry::FuncRegistry;
use crate::registry::ScalarArguments;

fn coerce_temporal(arg: Expr) -> Expr {
    if matches!(
        arg.get_type(),
        DataType::Date32 | DataType::TimestampMicros | DataType::Null
    ) {
        arg
    } else if let Expr::Literal(ScalarValue::Utf8(text)) = &arg {
        if let Ok(days) = goose_ir::parse_date32(text) {
            Expr::Literal(ScalarValue::Date32(days))
        } else if let Some(micros) = crate::temporal::parse_timestamp_literal(text) {
            Expr::Literal(ScalarValue::TimestampMicros(micros))
        } else {
            coerce_to(arg, &DataType::Date32)
        }
    } else {
        coerce_to(arg, &DataType::Date32)
    }
}

fn coerce_temporal_in_place(slot: &mut Expr) {
    if !matches!(
        slot.get_type(),
        DataType::Date32 | DataType::TimestampMicros | DataType::Null
    ) {
        let expr = slot.take();
        *slot = coerce_temporal(expr);
    }
}

pub(crate) fn check_scalar_function(
    func: ScalarFunc,
    mut args: Vec<Expr>,
    sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    let reg = FuncRegistry::get();
    let entry = reg.scalar(func).ok_or_else(|| {
        FunctionError::invalid_sql(format!("Unsupported scalar function: {func}"))
    })?;
    if !entry.sig.accepts_arity(args.len()) {
        exn::bail!(FunctionError::invalid_sql(format!(
            "Function {} received {} arguments",
            entry.sig.name,
            args.len()
        )));
    }

    match entry.arguments {
        ScalarArguments::Coerce(types) => {
            for (i, arg) in args.iter_mut().enumerate() {
                let kind = types[i.min(types.len() - 1)];
                let target = match kind {
                    ArgumentType::Temporal => {
                        coerce_temporal_in_place(arg);
                        continue;
                    }
                    ArgumentType::Text => DataType::Utf8,
                    ArgumentType::BigInt => DataType::Int64,
                    ArgumentType::Double => DataType::Float64,
                    _ if arg.get_type() == DataType::Null => continue,
                    ArgumentType::TextUnlessBinary if arg.get_type() == DataType::Binary => {
                        continue;
                    }
                    ArgumentType::TextUnlessBinary | ArgumentType::NullableText => DataType::Utf8,
                    ArgumentType::NullableBigInt => DataType::Int64,
                    ArgumentType::NullableDate => DataType::Date32,
                    ArgumentType::NullableVariant => DataType::Variant,
                };
                coerce_in_place(arg, &target);
            }
        }
        ScalarArguments::Any => {}
        ScalarArguments::StringConcat => {
            for (index, arg) in args.iter().enumerate() {
                let ty = arg.get_type();
                if matches!(ty, DataType::Utf8 | DataType::Null) {
                    continue;
                }
                let other = if index == 0 { 1 } else { 0 };
                let (id, help) = if ty == DataType::Variant {
                    (
                        goose_ir::TypeDiagnostic::VariantExtractionRequired,
                        "Extract the string with an explicit CAST to VARCHAR",
                    )
                } else {
                    (
                        goose_ir::TypeDiagnostic::ExplicitCastRequired,
                        "Use an explicit CAST to VARCHAR",
                    )
                };
                let mut error = FunctionError::type_mismatch(format!(
                    "String concatenation (||) requires VARCHAR, got {ty}. {help}."
                ));
                error.diagnostic = Some(id);
                error.span = sites[index].span;
                error.related_span = sites[other].span;
                error.conflicting_types = Some(Box::new([ty, args[other].get_type()]));
                exn::bail!(error);
            }
            for arg in &mut args {
                coerce_in_place(arg, &DataType::Utf8);
            }
        }
        ScalarArguments::Overloads {
            signatures,
            null_defaults,
        } => {
            let types: Vec<_> = args.iter().map(Expr::get_type).collect();
            let signature =
                crate::overload::resolve(entry.sig.name, &types, signatures, null_defaults)
                    .map_err(|mut error| {
                        let index = if error.diagnostic
                            == Some(goose_ir::TypeDiagnostic::NoMatchingSignature)
                        {
                            types.iter().enumerate().position(|(i, arg)| {
                                *arg != DataType::Null
                                    && !signatures.iter().any(|params| {
                                        params.get(i).is_some_and(|p| arg.widens_to(p))
                                    })
                            })
                        } else {
                            types.iter().position(|arg| *arg == DataType::Null)
                        };
                        error.span = index.and_then(|i| sites.get(i)?.span);
                        error
                    })?;
            for (arg, target) in args.iter_mut().zip(signature) {
                coerce_in_place(arg, target);
            }
        }
        ScalarArguments::Numeric | ScalarArguments::Round => {
            let dt = args[0].get_type();
            if dt != DataType::Null && !dt.is_numeric() {
                let message = match func {
                    ScalarFunc::Abs => format!("ABS not supported on {dt}"),
                    ScalarFunc::Round => format!("ROUND expects a numeric argument, got {dt}"),
                    _ => format!("{func} expects a numeric argument"),
                };
                exn::bail!(FunctionError::type_mismatch(message));
            }
            if func == ScalarFunc::Round
                && args.get(1).is_some_and(|e| e.get_type() != DataType::Null)
            {
                coerce_in_place(&mut args[1], &DataType::Int64);
            }
        }
        ScalarArguments::Common => {
            let inputs = sites
                .iter()
                .zip(&args)
                .map(|(site, e)| site.input(e))
                .collect::<Vec<_>>();
            let dt = common_type(&inputs, entry.sig.name)?;
            args = args.into_iter().map(|a| coerce_to(a, &dt)).collect();
        }
        ScalarArguments::NullIf => {
            let t0 = args[0].get_type();
            let t1 = args[1].get_type();
            if t0 != DataType::Null && t1 != DataType::Null && t0 != t1 {
                let common = common_super_type([t0.clone(), t1.clone()], "NULLIF")?;
                // NULLIF returns its first operand. Numeric equality can use both native
                // values, even when the common output type would round or overflow.
                if common == t0 && !(t0.is_numeric() && t1.is_numeric()) {
                    coerce_in_place(&mut args[1], &t0);
                }
            }
        }
        ScalarArguments::JsonScalar => {
            if !matches!(
                args[0].get_type(),
                DataType::Utf8 | DataType::Variant | DataType::Null
            ) || !matches!(args[1].get_type(), DataType::Utf8 | DataType::Null)
            {
                exn::bail!(FunctionError::type_mismatch(
                    "JSON_EXTRACT_SCALAR expects JSON text or Variant and a UTF-8 path"
                ));
            }
        }
        ScalarArguments::Series => {
            for arg in &mut args {
                let ty = arg.get_type();
                if !ty.is_integer() && ty != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(
                        "GENERATE_SERIES expects integer arguments"
                    ));
                }
                coerce_in_place(arg, &DataType::Int64);
            }
        }
        ScalarArguments::Array => {
            if !matches!(args[0].get_type(), DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(
                    "UNNEST expects a VARIANT array"
                ));
            }
        }
        ScalarArguments::ParseJson => {
            if !matches!(args[0].get_type(), DataType::Variant | DataType::Null) {
                coerce_in_place(&mut args[0], &DataType::Utf8);
            }
        }
        ScalarArguments::Priority => {
            if args.iter().any(|a| a.get_type() != DataType::Int64) {
                exn::bail!(FunctionError::type_mismatch(
                    "Sampling priority requires integer arguments"
                ));
            }
        }
        ScalarArguments::Subscript => {
            if !matches!(
                args[0].get_type(),
                DataType::Variant | DataType::Utf8 | DataType::Null
            ) {
                exn::bail!(FunctionError::type_mismatch(
                    "Subscript requires a Variant or JSON text"
                ));
            }
            if func == ScalarFunc::ArrayElement && args[1].get_type() == DataType::Utf8 {
                return Ok(goose_ir::scalar_fn(ScalarFunc::VariantGetField, args));
            }
            for a in &args[1..] {
                let ty = a.get_type();
                if !ty.is_integer() && ty != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "Array subscript requires an integer, got {ty}"
                    )));
                }
            }
        }
        ScalarArguments::Map => {
            if args
                .iter()
                .any(|arg| !matches!(arg.get_type(), DataType::Variant | DataType::Null))
            {
                exn::bail!(FunctionError::type_mismatch(
                    "MAP requires key and value arrays"
                ));
            }
        }
        ScalarArguments::ConvertTimezone => {
            if args.len() == 2 {
                coerce_in_place(&mut args[0], &DataType::Utf8);
                coerce_temporal_in_place(&mut args[1]);
            } else {
                coerce_in_place(&mut args[0], &DataType::Utf8);
                coerce_in_place(&mut args[1], &DataType::Utf8);
                coerce_temporal_in_place(&mut args[2]);
            }
        }
        ScalarArguments::ToTimestamp => {
            if args.len() == 1 {
                let dt = args[0].get_type();
                if dt != DataType::Null
                    && !dt.is_numeric()
                    && !matches!(
                        dt,
                        DataType::Utf8 | DataType::Date32 | DataType::TimestampMicros
                    )
                {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "TO_TIMESTAMP expects a numeric, string, date, or timestamp argument, got {dt}"
                    )));
                }
            } else {
                coerce_in_place(&mut args[0], &DataType::Utf8);
                coerce_in_place(&mut args[1], &DataType::Utf8);
            }
        }
        ScalarArguments::JsonObject => {
            if !args.len().is_multiple_of(2) {
                exn::bail!(FunctionError::invalid_sql(
                    "JSON_OBJECT requires an even number of arguments (key, value pairs)"
                ));
            }
            for [key, _] in args.as_chunks::<2>().0 {
                let kt = key.get_type();
                if !matches!(kt, DataType::Utf8 | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "JSON_OBJECT keys must be VARCHAR, got {kt}"
                    )));
                }
            }
        }
        ScalarArguments::JsonSet => {
            if args.len() < 3 || args.len().is_multiple_of(2) {
                exn::bail!(FunctionError::invalid_sql(
                    "JSON_SET requires a target Variant followed by (path, value) pairs"
                ));
            }
            let vt = args[0].get_type();
            if !matches!(vt, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "JSON_SET expects a Variant target, got {vt}"
                )));
            }
            for [path, _] in args[1..].as_chunks::<2>().0 {
                let pt = path.get_type();
                if !matches!(pt, DataType::Utf8 | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "JSON_SET path must be VARCHAR, got {pt}"
                    )));
                }
            }
        }
        ScalarArguments::JsonRemove => {
            let vt = args[0].get_type();
            if !matches!(vt, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "JSON_REMOVE expects a Variant target, got {vt}"
                )));
            }
            for path in &args[1..] {
                let pt = path.get_type();
                if !matches!(pt, DataType::Utf8 | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "JSON_REMOVE path must be VARCHAR, got {pt}"
                    )));
                }
            }
        }
        ScalarArguments::StrictVariant => {
            for arg in &args {
                let dt = arg.get_type();
                if !matches!(dt, DataType::Variant | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "{} expects Variant arguments, got {dt}",
                        entry.sig.name
                    )));
                }
            }
        }
        ScalarArguments::ArrayLookup => {
            let at = args[0].get_type();
            if !matches!(at, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "{} expects a Variant array, got {at}",
                    entry.sig.name
                )));
            }
        }
        ScalarArguments::ArraySort => {
            let at = args[0].get_type();
            if !matches!(at, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "ARRAY_SORT expects a Variant array, got {at}"
                )));
            }
            if let Some(dir) = args.get(1) {
                let dt = dir.get_type();
                if !matches!(dt, DataType::Utf8 | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "ARRAY_SORT direction must be VARCHAR, got {dt}"
                    )));
                }
            }
        }
        ScalarArguments::ArrayToString => {
            let at = args[0].get_type();
            if !matches!(at, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "ARRAY_TO_STRING expects a Variant array, got {at}"
                )));
            }
            let st = args[1].get_type();
            if !matches!(st, DataType::Utf8 | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "ARRAY_TO_STRING separator must be VARCHAR, got {st}"
                )));
            }
        }
        ScalarArguments::QuantifiedArray => {
            let at = args[1].get_type();
            if !matches!(at, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "Quantified ANY/ALL comparison expects a Variant array, got {at}"
                )));
            }
            for idx in [2, 3] {
                let dt = args[idx].get_type();
                if dt != DataType::Utf8 {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "Quantified ANY/ALL metadata argument must be VARCHAR, got {dt}"
                    )));
                }
            }
            if let goose_ir::Expr::Literal(sv) = &args[2] {
                match sv {
                    goose_ir::ScalarValue::Utf8(op)
                        if matches!(op.as_str(), "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") => {}
                    _ => exn::bail!(FunctionError::invalid_sql(
                        "Quantified ANY/ALL operator literal must be a valid comparison operator"
                    )),
                }
            }
            if let goose_ir::Expr::Literal(sv) = &args[3] {
                match sv {
                    goose_ir::ScalarValue::Utf8(quant)
                        if quant.eq_ignore_ascii_case("ANY")
                            || quant.eq_ignore_ascii_case("SOME")
                            || quant.eq_ignore_ascii_case("ALL") => {}
                    _ => exn::bail!(FunctionError::invalid_sql(
                        "Quantified ANY/ALL quantifier literal must be ANY, SOME, or ALL"
                    )),
                }
            }
        }
        ScalarArguments::CurrentSetting => {
            let name_ty = args[0].get_type();
            if !matches!(name_ty, DataType::Utf8 | DataType::Null) {
                let mut err = FunctionError::type_mismatch(format!(
                    "CURRENT_SETTING setting name must be VARCHAR, got {name_ty}"
                ));
                err.span = sites.first().and_then(|s| s.span);
                exn::bail!(err);
            }
            coerce_in_place(&mut args[0], &DataType::Utf8);

            let ok_ty = args[1].get_type();
            if !matches!(ok_ty, DataType::Boolean | DataType::Null) {
                let mut err = FunctionError::type_mismatch(format!(
                    "CURRENT_SETTING missing_ok must be BOOLEAN, got {ok_ty}"
                ));
                err.span = sites.get(1).and_then(|s| s.span);
                exn::bail!(err);
            }
            coerce_in_place(&mut args[1], &DataType::Boolean);

            let snap_ty = args[2].get_type();
            if snap_ty != DataType::Variant {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "CURRENT_SETTING snapshot must be VARIANT, got {snap_ty}"
                )));
            }
        }
    }
    Ok(goose_ir::scalar_fn(func, args))
}
