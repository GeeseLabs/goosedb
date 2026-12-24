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

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UntypedExpr;
use goose_ir::UntypedSortExpr;
use goose_ir::UntypedWindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFrameBound;
use goose_ir::WindowFrameUnits;
use goose_ir::WindowFunc;

use super::SelectAliases;
use super::ensure_arity_untyped;
use super::object_name_str;
use crate::binder::SqlBinder;
use crate::binder::scope::BindScope;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::DuplicateTreatment;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::Function;
use crate::syntax::ast::FunctionArg;
use crate::syntax::ast::FunctionArgExpr;
use crate::syntax::ast::FunctionArguments;
use crate::syntax::ast::Value;

impl SqlBinder<'_> {
    pub(super) fn lower_function(
        &self,
        func: &Function,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let fname = object_name_str(&func.name).to_ascii_uppercase();
        let count_if = fname == "COUNT_IF";
        let aggregate = if count_if {
            Some(AggFunc::Count)
        } else {
            aggregate_func_kind(&fname)
        };
        if func.filter.is_some() && aggregate.is_none() && func.over.is_none() {
            exn::bail!(SqlError::invalid_sql(format!(
                "FILTER on {fname} is not supported"
            )));
        }
        if !func.within_group.is_empty()
            && !matches!(
                fname.as_str(),
                "PERCENTILE_CONT" | "MODE" | "PERCENTILE_DISC"
            )
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "Unsupported modifiers on {fname}"
            )));
        }
        if matches!(func.args, FunctionArguments::None)
            && func.over.is_none()
            && func.null_treatment.is_none()
            && let [part] = func.name.0.as_slice()
            && part.quote_style.is_none()
        {
            let ident = part;
            if let Some(expr) = self.try_resolve_name_untyped(scope, None, ident.into(), aliases)? {
                return Ok(expr);
            }
        }
        let mut clause_order_by: Option<&[ast::OrderByExpr]> = None;
        let mut clause_limit: Option<&SqlExpr> = None;
        let mut clause_null_treatment: Option<ast::NullTreatment> = None;
        let (args_list, distinct) = match &func.args {
            FunctionArguments::None => (&[][..], false),
            FunctionArguments::List(al) => {
                for clause in &al.clauses {
                    match clause {
                        ast::FunctionArgumentClause::OrderBy(keys) => {
                            if clause_order_by.is_some() {
                                exn::bail!(SqlError::invalid_sql(format!(
                                    "Duplicate ORDER BY clause on {fname}"
                                )));
                            }
                            if func.over.is_some()
                                || !matches!(
                                    aggregate,
                                    Some(AggFunc::ArrayAgg | AggFunc::StringAgg)
                                )
                            {
                                exn::bail!(SqlError::invalid_sql(format!(
                                    "Unsupported argument clause on {fname}"
                                )));
                            }
                            clause_order_by = Some(keys.as_slice());
                        }
                        ast::FunctionArgumentClause::Limit(expr) => {
                            if clause_limit.is_some() {
                                exn::bail!(SqlError::invalid_sql(format!(
                                    "Duplicate LIMIT clause on {fname}"
                                )));
                            }
                            if func.over.is_some() || aggregate != Some(AggFunc::ArrayAgg) {
                                exn::bail!(SqlError::invalid_sql(format!(
                                    "Unsupported LIMIT clause on {fname}"
                                )));
                            }
                            clause_limit = Some(expr);
                        }
                        ast::FunctionArgumentClause::NullTreatment(nt) => {
                            if clause_null_treatment.is_some() {
                                exn::bail!(SqlError::invalid_sql(format!(
                                    "Duplicate NULLS treatment clause on {fname}"
                                )));
                            }
                            clause_null_treatment = Some(nt.clone());
                        }
                    }
                }
                if al.duplicate_treatment.is_some() && aggregate.is_none() {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "ALL/DISTINCT on scalar function {fname} is not supported"
                    )));
                }
                (
                    al.args.as_slice(),
                    al.duplicate_treatment == Some(DuplicateTreatment::Distinct),
                )
            }
        };
        let null_treatment = match (clause_null_treatment, func.null_treatment.clone()) {
            (Some(_), Some(_)) => {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate IGNORE/RESPECT NULLS modifier on {fname}"
                )));
            }
            (Some(nt), None) | (None, Some(nt)) => Some(nt),
            (None, None) => None,
        };
        let ignore_nulls = matches!(null_treatment, Some(ast::NullTreatment::IgnoreNulls));
        if null_treatment.is_some() {
            let allowed = if func.over.is_some() {
                window_func_kind(&fname).is_some_and(WindowFunc::supports_null_treatment)
            } else {
                aggregate.is_some_and(AggFunc::supports_ignore_nulls)
            };
            if !allowed {
                exn::bail!(SqlError::invalid_sql(format!(
                    "IGNORE/RESPECT NULLS is not supported on {fname}"
                )));
            }
        }
        let limit = match clause_limit {
            Some(expr) => {
                let bound = self.bind_expr(expr, &BindScope::default()).map_err(|_| {
                    SqlError::invalid_sql("ARRAY_AGG LIMIT must be a positive integer constant")
                })?;
                let val = goose_function::FuncRegistry::get()
                    .eval_constant_expr(&bound)
                    .ok_or_else(|| {
                        SqlError::invalid_sql("ARRAY_AGG LIMIT must be a positive integer constant")
                    })?;
                let Some(n) = val.as_integer() else {
                    exn::bail!(SqlError::invalid_sql(
                        "ARRAY_AGG LIMIT must be a positive integer constant"
                    ));
                };
                if n <= 0 {
                    exn::bail!(SqlError::invalid_sql("ARRAY_AGG LIMIT must be positive"));
                }
                let n = u64::try_from(n)
                    .map_err(|_| SqlError::overflow("ARRAY_AGG LIMIT exceeds supported range"))?;
                Some(n)
            }
            None => None,
        };

        let unquoted = matches!(func.name.0.as_slice(), [part] if part.quote_style.is_none());
        if fname == "COLUMNS" && unquoted {
            exn::bail!(SqlError::invalid_sql(
                "COLUMNS expects one string literal and must be a whole SELECT item"
            ));
        }
        if fname == "TRY" && unquoted {
            exn::bail!(SqlError::invalid_sql(
                "Unsupported SQL function: TRY. Use TRY_CAST, TRY_PARSE_JSON, TRY_STRPTIME, TRY_BASE64_DECODE, or DIV0 instead"
            ));
        }

        if fname == "GROUPING" && unquoted {
            if func.over.is_some() || distinct || !(1..=63).contains(&args_list.len()) {
                exn::bail!(SqlError::invalid_sql(
                    "GROUPING requires 1 through 63 unmodified arguments"
                ));
            }
            let untyped_args = self.lower_fn_args(args_list, scope, aliases)?;
            let schema = self.schema_with_specials(&scope.schema());
            let mut typed = Vec::with_capacity(untyped_args.len());
            for arg in untyped_args {
                typed.push(
                    goose_function::type_check(arg, &schema).map_err(SqlError::from_function)?,
                );
            }
            let display = super::SelectSpecials::grouping_display_name(&typed);
            let id = goose_ir::next_column_id();
            self.specials.borrow_mut().groupings.insert(id, typed);
            return Ok(UntypedExpr::Column {
                id,
                qualifier: None,
                name: display,
            });
        }
        if count_if {
            return self.lower_count_if(func, (args_list, distinct), (scope, aliases));
        }
        if let Some(over) = &func.over {
            return self.lower_window_function(
                func,
                &fname,
                (args_list, distinct),
                over,
                None,
                ignore_nulls,
                (scope, aliases),
            );
        }
        if let Some(kind) = aggregate {
            return self.lower_aggregate_function(
                func,
                &fname,
                kind,
                (args_list, distinct),
                ignore_nulls,
                limit,
                clause_order_by,
                (scope, aliases),
            );
        }
        self.lower_scalar_function(&fname, args_list, (scope, aliases))
    }

    /// `COUNT_IF(p)` is `COUNT(*) FILTER (WHERE p)`: it counts the rows where `p` is true.
    /// An explicit FILTER selects rows before the argument can raise an error.
    /// Both aggregate and window forms count only rows where both predicates are true.
    fn lower_count_if(
        &self,
        func: &Function,
        (args_list, distinct): (&[FunctionArg], bool),
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args_list else {
            exn::bail!(SqlError::invalid_sql(
                "COUNT_IF expects one Boolean argument"
            ));
        };
        if distinct {
            exn::bail!(SqlError::invalid_sql("COUNT_IF does not accept DISTINCT"));
        }
        let predicate = Self::locate_operand(self.lower_expr(arg, scope, aliases)?, arg);
        let schema = self.schema_with_specials(&scope.schema());
        let checked = goose_function::type_check(predicate.clone(), &schema)
            .map_err(SqlError::from_function)?;
        let found = checked.get_type();
        if !matches!(found, DataType::Boolean | DataType::Null) {
            exn::bail!(
                SqlError::type_mismatch(format!(
                    "COUNT_IF expects a Boolean argument, got {found}"
                ))
                .with_span(arg.span)
            );
        }
        if self.specials.borrow().untyped_contains_special(&predicate) {
            exn::bail!(SqlError::invalid_sql(
                "FILTER expects a Boolean predicate without aggregate, window, or GROUPING functions"
            ));
        }
        let star = [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)];
        if let Some(over) = &func.over {
            return self.lower_window_function(
                func,
                "COUNT",
                (&star, false),
                over,
                Some((predicate, checked.is_infallible())),
                false,
                (scope, aliases),
            );
        }
        let mut count = self.lower_aggregate_function(
            func,
            "COUNT",
            AggFunc::Count,
            (&star, false),
            false,
            None,
            None,
            (scope, aliases),
        )?;
        let UntypedExpr::Aggregate { filter, .. } = &mut count else {
            unreachable!("COUNT lowers to an aggregate");
        };
        *filter = Some(Box::new(combine_count_if_filter(
            filter.take(),
            predicate,
            checked.is_infallible(),
        )));
        Ok(count)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Window lowering bundles AST node, parsed modifiers, optional COUNT_IF filter, and binding scope"
    )]
    fn lower_window_function(
        &self,
        func: &Function,
        fname: &str,
        (args_list, distinct): (&[FunctionArg], bool),
        over: &ast::WindowType,
        extra_filter: Option<(UntypedExpr, bool)>,
        ignore_nulls: bool,
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        if distinct {
            exn::bail!(SqlError::invalid_sql(
                "DISTINCT inside a window is not supported"
            ));
        }
        let inherited;
        let spec = match over {
            ast::WindowType::NamedWindow(name) => lookup_window(&self.named_windows, name)?,
            ast::WindowType::WindowSpec(spec) if spec.window_name.is_some() => {
                inherited = extend_window(&self.named_windows, spec)?;
                &inherited
            }
            ast::WindowType::WindowSpec(spec) => spec,
        };
        let kind = window_func_kind(fname)
            .ok_or_else(|| SqlError::invalid_sql(format!("Unsupported window function {fname}")))?;
        let args = if kind == WindowFunc::Count
            && matches!(args_list, [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)])
        {
            Vec::new()
        } else {
            let args = self.lower_fn_args(args_list, scope, aliases)?;
            if kind == WindowFunc::Ntile {
                ensure_arity_untyped(fname, &args, 1)?;
            } else if !kind.is_value() {
                ensure_arity_untyped(fname, &args, usize::from(kind.aggregate().is_some()))?;
            }
            args
        };
        let partition_by = spec
            .partition_by
            .iter()
            .map(|e| self.lower_expr(e, scope, aliases))
            .collect::<Result<Vec<_>, _>>()?;
        let mut order_by = Vec::with_capacity(spec.order_by.len());
        for s in &spec.order_by {
            order_by.push(UntypedSortExpr {
                expr: self.lower_expr(&s.expr, scope, aliases)?,
                asc: !matches!(s.options.sort, Some(ast::OrderBySort::Desc)),
                nulls_first: s.options.nulls_first.unwrap_or(false),
            });
        }
        let frame = spec
            .window_frame
            .as_ref()
            .map(|frame| bind_window_frame(self, frame))
            .transpose()?;
        let mut filter = func
            .filter
            .as_ref()
            .map(|p| self.lower_expr(p, scope, aliases).map(Box::new))
            .transpose()?;
        if let Some((predicate, infallible)) = extra_filter {
            filter = Some(Box::new(combine_count_if_filter(
                filter, predicate, infallible,
            )));
        }
        let w = UntypedWindowExpr {
            func: kind,
            args,
            partition_by,
            order_by,
            frame,
            filter,
            ignore_nulls,
        };
        {
            let specials = self.specials.borrow();
            if w.args
                .iter()
                .chain(&w.partition_by)
                .chain(w.order_by.iter().map(|s| &s.expr))
                .any(|e| specials.untyped_contains_window(e))
            {
                exn::bail!(SqlError::invalid_sql(
                    "Nested window functions are not supported"
                ));
            }
            if w.filter
                .as_deref()
                .is_some_and(|e| specials.untyped_contains_special(e))
            {
                exn::bail!(SqlError::invalid_sql(
                    "FILTER expects a Boolean predicate without aggregate, window, or GROUPING functions"
                ));
            }
        }
        let schema = self.schema_with_specials(&scope.schema());
        let typed =
            goose_function::type_check_window(w, &schema).map_err(SqlError::from_function)?;
        let wid = goose_ir::next_column_id();
        let display = func.window_name.clone();
        self.specials
            .borrow_mut()
            .windows
            .insert(wid, (display.clone(), typed));
        Ok(UntypedExpr::Column {
            id: wid,
            qualifier: None,
            name: display,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Aggregate lowering bundles AST node, parsed modifiers (ignore_nulls/limit/order_by), and binding scope"
    )]
    fn lower_aggregate_function(
        &self,
        func: &Function,
        fname: &str,
        kind: AggFunc,
        (args_list, distinct): (&[FunctionArg], bool),
        ignore_nulls: bool,
        limit: Option<u64>,
        clause_order_by: Option<&[ast::OrderByExpr]>,
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        if kind == AggFunc::Count && args_list.is_empty() {
            exn::bail!(SqlError::invalid_sql("COUNT expects one argument or *"));
        }
        let mut args = if kind == AggFunc::Count
            && !distinct
            && matches!(args_list, [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)])
        {
            Vec::new()
        } else {
            self.lower_fn_args(args_list, scope, aliases)?
        };
        let mut order_by = Vec::new();
        if matches!(fname, "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE") {
            let [sort] = func.within_group.as_slice() else {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{fname} requires a single WITHIN GROUP order key"
                )));
            };
            let key = self.lower_expr(&sort.expr, scope, aliases)?;
            let desc = matches!(sort.options.sort, Some(ast::OrderBySort::Desc));
            if fname != "PERCENTILE_CONT" {
                order_by.push(UntypedSortExpr {
                    expr: key.clone(),
                    asc: !desc,
                    nulls_first: sort.options.nulls_first.unwrap_or(false),
                });
            }
            if fname == "MODE" {
                ensure_arity_untyped(fname, &args, 0)?;
                args = vec![key];
            } else {
                let [quantile]: [UntypedExpr; 1] = args
                    .try_into()
                    .map_err(|_| SqlError::invalid_sql(format!("{fname} expects one quantile")))?;
                let quantile = if desc && fname == "PERCENTILE_CONT" {
                    UntypedExpr::BinaryExpr {
                        left: Box::new(UntypedExpr::Literal(ScalarValue::Float64(1.0))),
                        op: BinaryOp::Sub,
                        right: Box::new(quantile),
                    }
                } else {
                    quantile
                };
                args = vec![key, quantile];
            }
        }
        let filter = func
            .filter
            .as_ref()
            .map(|p| self.lower_expr(p, scope, aliases).map(Box::new))
            .transpose()?;
        if fname == "QUANTILE_CONT" {
            if args_list.len() != 2 {
                exn::bail!(SqlError::signature(format!(
                    "Function QUANTILE_CONT expects 2 arguments, got {}",
                    args_list.len()
                )));
            }
            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(raw_q)) = &args_list[1]
                && let Some(elements) = unwrap_array_literal(raw_q)
            {
                if filter
                    .as_deref()
                    .is_some_and(|e| self.specials.borrow().untyped_contains_special(e))
                {
                    exn::bail!(SqlError::invalid_sql(
                        "FILTER expects a Boolean predicate without aggregate, window, or GROUPING functions"
                    ));
                }
                let x = args.into_iter().next().expect("QUANTILE_CONT value arg");
                let mut quantiles = Vec::with_capacity(elements.len());
                for elem in elements {
                    let q = self.lower_expr(elem, scope, aliases)?;
                    quantiles.push(UntypedExpr::Aggregate {
                        func: AggFunc::PercentileCont,
                        order_by: Vec::new(),
                        args: vec![x.clone(), q],
                        distinct,
                        ignore_nulls,
                        limit,
                        filter: filter.clone(),
                    });
                }
                if quantiles.is_empty() {
                    let schema = self.schema_with_specials(&scope.schema());
                    let checked = goose_function::type_check(x.clone(), &schema)
                        .map_err(SqlError::from_function)?;
                    let dt = checked.get_type();
                    if !dt.is_numeric() && dt != DataType::Null {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Invalid arguments for QUANTILE_CONT: expected numeric value, got {dt}"
                        )));
                    }
                }
                let count = UntypedExpr::Aggregate {
                    func: AggFunc::Count,
                    order_by: Vec::new(),
                    args: vec![x],
                    distinct: false,
                    ignore_nulls: false,
                    limit: None,
                    filter,
                };
                return Ok(UntypedExpr::Case {
                    operand: None,
                    when_then: vec![(
                        UntypedExpr::BinaryExpr {
                            left: Box::new(count),
                            op: BinaryOp::Eq,
                            right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(0))),
                        },
                        UntypedExpr::Literal(ScalarValue::Null(DataType::Variant)),
                    )],
                    else_expr: Some(Box::new(UntypedExpr::ScalarFunction {
                        func: ScalarFunc::MakeArray,
                        args: quantiles,
                    })),
                });
            }
            ensure_arity_untyped(fname, &args, 2)?;
        }
        if let Some(keys) = clause_order_by {
            for key in keys {
                order_by.push(UntypedSortExpr {
                    expr: self.lower_expr(&key.expr, scope, aliases)?,
                    asc: !matches!(key.options.sort, Some(ast::OrderBySort::Desc)),
                    nulls_first: key.options.nulls_first.unwrap_or(false),
                });
            }
        }
        {
            let specials = self.specials.borrow();
            if order_by
                .iter()
                .any(|s| specials.untyped_contains_special(&s.expr))
            {
                exn::bail!(SqlError::invalid_sql(
                    "Aggregate ORDER BY cannot contain aggregates or windows"
                ));
            }
            if filter
                .as_deref()
                .is_some_and(|e| specials.untyped_contains_special(e))
            {
                exn::bail!(SqlError::invalid_sql(
                    "FILTER expects a Boolean predicate without aggregate, window, or GROUPING functions"
                ));
            }
        }
        Ok(UntypedExpr::Aggregate {
            func: kind,
            order_by,
            args,
            distinct,
            ignore_nulls,
            limit,
            filter,
        })
    }

    fn lower_scalar_function(
        &self,
        fname: &str,
        args_list: &[FunctionArg],
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        if matches!(fname, "NOW" | "CURRENT_TIMESTAMP" | "CURRENT_DATE") {
            ensure_arity_untyped(fname, &self.lower_fn_args(args_list, scope, aliases)?, 0)?;
            let time = self.statement_time_micros()?;
            return Ok(UntypedExpr::Literal(if fname == "CURRENT_DATE" {
                let day = time.div_euclid(goose_function::temporal::MICROS_PER_DAY);
                ScalarValue::Date32(
                    i32::try_from(day)
                        .map_err(|_| SqlError::overflow("Current UTC date is out of range"))?,
                )
            } else {
                ScalarValue::TimestampMicros(time)
            }));
        }
        if fname == "DATE_BIN" {
            let [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(interval)),
                tail @ ..,
            ] = args_list
            else {
                exn::bail!(SqlError::invalid_sql(
                    "DATE_BIN requires an INTERVAL as its first argument"
                ));
            };
            if !(1..=2).contains(&tail.len()) {
                exn::bail!(SqlError::invalid_sql(
                    "Invalid number of arguments to DATE_BIN"
                ));
            }
            let (unit, count) = self
                .additive_operand(interval, scope, aliases)?
                .into_width()
                .ok_or_else(|| SqlError::invalid_sql("DATE_BIN requires an interval width"))?
                .into_parts()?;
            let mut args = vec![UntypedExpr::Literal(ScalarValue::Utf8(unit)), count];
            args.extend(self.lower_fn_args(tail, scope, aliases)?);
            if tail.len() == 1 {
                args.push(UntypedExpr::Literal(ScalarValue::TimestampMicros(0)));
            }
            return Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::DateBin,
                args,
            });
        }
        if fname == "EPOCH" {
            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args_list else {
                exn::bail!(SqlError::signature(format!(
                    "Function EPOCH expects 1 arguments, got {}",
                    args_list.len()
                )));
            };
            return self.lower_epoch(arg, scope, aliases);
        }
        if fname == "DATE_PART"
            && let [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(unit_expr)),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(val_expr)),
            ] = args_list
            && matches!(
                self.lower_expr(unit_expr, scope, aliases)?,
                UntypedExpr::Literal(ScalarValue::Utf8(ref unit))
                    if unit.trim().eq_ignore_ascii_case("epoch")
            )
        {
            return self.lower_epoch(val_expr, scope, aliases);
        }
        let spec = scalar_function_spec(fname);
        if spec.is_none()
            && !matches!(
                fname,
                "DATE_PART" | "IF" | "MOD" | "LOG" | "ROUND" | "SUBSTR" | "SUBSTRING"
            )
        {
            let mut message = format!("Unsupported SQL function: {fname}");
            if let Some(candidate) = suggest_sql_function(fname) {
                message.push_str(&format!(". Did you mean '{candidate}'?"));
            }
            exn::bail!(SqlError::invalid_sql(message));
        }
        if matches!(spec, Some((ScalarFunc::DateAdd, _)))
            && let [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr {
                    kind: ExprKind::Identifier(unit),
                    ..
                })),
                tail @ ..,
            ] = args_list
            && unit.quote_style.is_none()
            && goose_ir::types::TemporalUnit::parse(&unit.value).is_some()
        {
            let mut args = vec![UntypedExpr::Literal(ScalarValue::Utf8(unit.value.clone()))];
            args.extend(self.lower_fn_args(tail, scope, aliases)?);
            return Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::DateAdd,
                args,
            });
        }
        let mut bound_args = self.lower_fn_args(args_list, scope, aliases)?;
        if fname == "IF"
            || spec
                .and_then(|(func, _)| goose_function::FuncRegistry::get().scalar(func))
                .is_some_and(|entry| entry.needs_argument_spans())
        {
            for (arg, source) in bound_args.iter_mut().zip(args_list) {
                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = source {
                    *arg = Self::locate_operand(arg.take(), expr);
                }
            }
        }
        match fname {
            "DATE_PART"
                if matches!(
                    bound_args.first(),
                    Some(UntypedExpr::Literal(ScalarValue::Utf8(unit)))
                        if unit.trim().eq_ignore_ascii_case("epoch")
                ) =>
            {
                ensure_arity_untyped(fname, &bound_args, 2)?;
                Ok(UntypedExpr::ScalarFunction {
                    func: ScalarFunc::ExtractEpoch,
                    args: bound_args.into_iter().skip(1).collect(),
                })
            }
            "IF" => {
                let [cond, then_expr, else_expr]: [UntypedExpr; 3] = bound_args
                    .try_into()
                    .map_err(|_| SqlError::invalid_sql("IF expects three arguments"))?;
                Ok(UntypedExpr::Case {
                    operand: None,
                    when_then: vec![(cond, then_expr)],
                    else_expr: Some(Box::new(else_expr)),
                })
            }
            "MOD" => {
                let [left, right]: [UntypedExpr; 2] = bound_args
                    .try_into()
                    .map_err(|_| SqlError::invalid_sql("MOD expects two arguments"))?;
                Ok(UntypedExpr::BinaryExpr {
                    left: Box::new(left),
                    op: BinaryOp::Mod,
                    right: Box::new(right),
                })
            }
            "LOG" => {
                if bound_args.len() == 1 {
                    exn::bail!(SqlError::invalid_sql(
                        "LOG requires two arguments: LOG(base, x). Use LN(x) or LOG10(x) for single-argument logarithms"
                    ));
                }
                ensure_arity_untyped(fname, &bound_args, 2)?;
                Ok(UntypedExpr::ScalarFunction {
                    func: ScalarFunc::Log,
                    args: bound_args,
                })
            }
            "ROUND" if (1..=2).contains(&bound_args.len()) => Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::Round,
                args: bound_args,
            }),
            "SUBSTR" | "SUBSTRING" if (2..=3).contains(&bound_args.len()) => {
                Ok(UntypedExpr::ScalarFunction {
                    func: ScalarFunc::Substring,
                    args: bound_args,
                })
            }
            _ => {
                let Some((func, arity)) = spec else {
                    let mut message = format!("Unsupported SQL function: {fname}");
                    if let Some(candidate) = suggest_sql_function(fname) {
                        message.push_str(&format!(". Did you mean '{candidate}'?"));
                    }
                    exn::bail!(SqlError::invalid_sql(message));
                };
                if let Some(expected) = arity {
                    ensure_arity_untyped(fname, &bound_args, expected)?;
                }
                Ok(UntypedExpr::ScalarFunction {
                    func,
                    args: bound_args,
                })
            }
        }
    }

    fn lower_fn_args(
        &self,
        args: &[FunctionArg],
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<Vec<UntypedExpr>, SqlError> {
        let mut out = Vec::with_capacity(args.len());
        for a in args {
            match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                    out.push(self.lower_expr(e, scope, aliases)?);
                }
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                    exn::bail!(SqlError::invalid_sql(
                        "Only COUNT(*) accepts a wildcard argument"
                    ));
                }
                _ => {
                    exn::bail!(SqlError::invalid_sql("Unsupported function argument"));
                }
            }
        }
        Ok(out)
    }
}

fn unwrap_array_literal(mut expr: &SqlExpr) -> Option<&[SqlExpr]> {
    loop {
        match &expr.kind {
            ExprKind::Nested(inner) => expr = inner,
            ExprKind::Array(items) => return Some(items.as_slice()),
            _ => return None,
        }
    }
}

fn aggregate_func_kind(name: &str) -> Option<AggFunc> {
    Some(match name {
        "COUNT" => AggFunc::Count,
        "SUM" => AggFunc::Sum,
        "AVG" => AggFunc::Avg,
        "MIN" => AggFunc::Min,
        "MAX" => AggFunc::Max,
        "STDDEV_POP" => AggFunc::StddevPop,
        "VAR_SAMP" | "VARIANCE" => AggFunc::VarSamp,
        "VAR_POP" => AggFunc::VarPop,
        "CORR" => AggFunc::Corr,
        "COVAR_POP" => AggFunc::CovarPop,
        "COVAR_SAMP" => AggFunc::CovarSamp,
        "STDDEV" | "STDDEV_SAMP" => AggFunc::StddevSamp,
        "ANY_VALUE" => AggFunc::AnyValue,
        "BOOL_AND" | "EVERY" => AggFunc::BoolAnd,
        "BOOL_OR" => AggFunc::BoolOr,
        "ARG_MAX" | "MAX_BY" => AggFunc::ArgMax,
        "ARG_MIN" | "MIN_BY" => AggFunc::ArgMin,
        "STRING_AGG" | "LISTAGG" => AggFunc::StringAgg,
        "ARRAY_AGG" | "JSON_ARRAYAGG" => AggFunc::ArrayAgg,
        "JSON_OBJECT_AGG" => AggFunc::JsonObjectAgg,
        "APPROX_COUNT_DISTINCT" => AggFunc::ApproxCountDistinct,
        "APPROX_PERCENTILE" => AggFunc::ApproxPercentile,
        "APPROX_QUANTILE" => AggFunc::ApproxQuantile,
        "APPROX_QUANTILES" => AggFunc::ApproxQuantiles,
        "BIT_AND" | "BIT_AND_AGG" => AggFunc::BitAndAgg,
        "BIT_OR" | "BIT_OR_AGG" => AggFunc::BitOrAgg,
        "BIT_XOR" | "BIT_XOR_AGG" => AggFunc::BitXorAgg,
        "MEDIAN" => AggFunc::Median,
        "MODE" => AggFunc::Mode,
        "PERCENTILE_DISC" => AggFunc::PercentileDisc,
        "PERCENTILE_CONT" | "QUANTILE_CONT" => AggFunc::PercentileCont,
        _ => return None,
    })
}

fn window_func_kind(name: &str) -> Option<WindowFunc> {
    Some(match name {
        "RANK" => WindowFunc::Rank,
        "DENSE_RANK" => WindowFunc::DenseRank,
        "ROW_NUMBER" => WindowFunc::RowNumber,
        "NTILE" => WindowFunc::Ntile,
        "PERCENT_RANK" => WindowFunc::PercentRank,
        "CUME_DIST" => WindowFunc::CumeDist,
        "LAG" => WindowFunc::Lag,
        "LEAD" => WindowFunc::Lead,
        "FIRST_VALUE" => WindowFunc::FirstValue,
        "LAST_VALUE" => WindowFunc::LastValue,
        "NTH_VALUE" => WindowFunc::NthValue,
        "COUNT" => WindowFunc::Count,
        "SUM" => WindowFunc::Sum,
        "AVG" => WindowFunc::Avg,
        "MIN" => WindowFunc::Min,
        "MAX" => WindowFunc::Max,
        _ => return None,
    })
}

fn scalar_function_spec(name: &str) -> Option<(ScalarFunc, Option<usize>)> {
    use ScalarFunc::*;

    let canonical = match name {
        "INSTR" => "STRPOS",
        "REGEXP_LIKE" => "REGEXP_MATCHES",
        "CEILING" => "CEIL",
        "POW" => "POWER",
        "CHAR_LENGTH" => "LENGTH",
        "LIST_CONTAINS" => "ARRAY_CONTAINS",
        other => other,
    };
    let func = ScalarFunc::from_name(canonical)?;
    let arity = match func {
        // These are internal, removed from public SQL, or handled by dedicated syntax above.
        ExtractYear | Substring | ConcatStrict | Like | Round | ExtractMonth | ExtractDay
        | SamplePriority | MakeArray | DateBin | TimeBucket | ExtractEpoch | DateParse
        | VariantGet | VariantGetStr | VariantGetField | VariantGetFieldStr | IsNullValue
        | JsonExtractScalar => return None,
        Pi | Random | Uuid | UuidV7 => Some(0),
        FromUnixtime | Upper | Lower | Length | OctetLength | Hex | Unhex | Abs | ParseJson
        | TryParseJson | ToJson | VariantTypeof | ArrayLength | ObjectKeys | StripNullValues
        | JsonValid | ArrayCompact | ArrayDistinct | EpochMs | Md5 | Sha256 | Base64Encode
        | Base64Decode | TryBase64Decode | ZeroIfNull | NullIfZero | Cbrt | Sin | Cos | Tan
        | Asin | Acos | Atan | Degrees | Radians | IsNan | IsInf => Some(1),
        ArrayElement | MakeMap | NullIf | JsonExtract | JsonExtractString | ArrayContains
        | ArrayPosition | ArrayToString | ArraysOverlap | Log | Div0 | Atan2 => Some(2),
        ArraySlice | MakeDate => Some(3),
        WidthBucket => Some(4),
        MakeTimestamp => Some(6),
        _ => None,
    };
    Some((func, arity))
}

fn suggest_sql_function(name: &str) -> Option<&'static str> {
    const EXTRA_SQL_FUNCTIONS: &[&str] = &[
        "COUNT",
        "COUNT_IF",
        "SUM",
        "AVG",
        "MIN",
        "MAX",
        "STDDEV",
        "STDDEV_POP",
        "STDDEV_SAMP",
        "VARIANCE",
        "VAR_POP",
        "VAR_SAMP",
        "CORR",
        "COVAR_POP",
        "COVAR_SAMP",
        "ANY_VALUE",
        "BOOL_AND",
        "BOOL_OR",
        "ARG_MAX",
        "ARG_MIN",
        "STRING_AGG",
        "ARRAY_AGG",
        "JSON_ARRAYAGG",
        "JSON_OBJECT_AGG",
        "APPROX_COUNT_DISTINCT",
        "APPROX_PERCENTILE",
        "APPROX_QUANTILE",
        "APPROX_QUANTILES",
        "BIT_AND",
        "BIT_AND_AGG",
        "BIT_OR",
        "BIT_OR_AGG",
        "BIT_XOR",
        "BIT_XOR_AGG",
        "MEDIAN",
        "MODE",
        "PERCENTILE_DISC",
        "PERCENTILE_CONT",
        "QUANTILE_CONT",
        "EPOCH",
        "LIST_CONTAINS",
        "RANK",
        "DENSE_RANK",
        "ROW_NUMBER",
        "NTILE",
        "PERCENT_RANK",
        "CUME_DIST",
        "LAG",
        "LEAD",
        "FIRST_VALUE",
        "LAST_VALUE",
        "NTH_VALUE",
        "SUBSTR",
        "IF",
        "MOD",
        "DATE_ADD",
        "DATE_DIFF",
        "DATE_TRUNC",
        "INSTR",
        "REGEXP_LIKE",
        "CEILING",
        "POW",
        "CHAR_LENGTH",
    ];
    let scalar = ScalarFunc::ALL.iter().filter_map(|func| {
        if matches!(
            func,
            ScalarFunc::ExtractYear
                | ScalarFunc::ExtractMonth
                | ScalarFunc::ExtractDay
                | ScalarFunc::ExtractEpoch
                | ScalarFunc::SamplePriority
                | ScalarFunc::MakeArray
                | ScalarFunc::ConcatStrict
                | ScalarFunc::Like
                | ScalarFunc::TimeBucket
                | ScalarFunc::DateParse
                | ScalarFunc::VariantGet
                | ScalarFunc::VariantGetStr
                | ScalarFunc::VariantGetField
                | ScalarFunc::VariantGetFieldStr
                | ScalarFunc::IsNullValue
                | ScalarFunc::JsonExtractScalar
        ) {
            return None;
        }
        let candidate = func.name();
        candidate
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            .then_some(candidate)
    });
    crate::binder::scope::suggest_name(name, scalar.chain(EXTRA_SQL_FUNCTIONS.iter().copied()))
}

fn combine_count_if_filter(
    existing: Option<Box<UntypedExpr>>,
    predicate: UntypedExpr,
    infallible: bool,
) -> UntypedExpr {
    match existing {
        None => predicate,
        // Keep simple predicates eligible for the ordinary conjunction fast path.
        Some(narrowed) if infallible => UntypedExpr::BinaryExpr {
            left: narrowed,
            op: BinaryOp::And,
            right: Box::new(predicate),
        },
        // FILTER accepts only TRUE. AND would still evaluate its right side
        // on NULL, including arguments that can fail on the excluded rows.
        Some(narrowed) => UntypedExpr::Case {
            operand: None,
            when_then: vec![(*narrowed, predicate)],
            else_expr: Some(Box::new(UntypedExpr::Literal(ScalarValue::Boolean(false)))),
        },
    }
}

fn bind_window_frame(
    binder: &SqlBinder<'_>,
    frame: &ast::WindowFrame,
) -> exn::Result<WindowFrame, SqlError> {
    let units = match frame.units {
        ast::WindowFrameUnits::Rows => WindowFrameUnits::Rows,
        ast::WindowFrameUnits::Range => WindowFrameUnits::Range,
        ast::WindowFrameUnits::Groups => {
            exn::bail!(SqlError::invalid_sql(
                "GROUPS window frames are not supported"
            ));
        }
    };
    let bound = |b: &ast::WindowFrameBound| -> exn::Result<WindowFrameBound, SqlError> {
        use ast::WindowFrameBound as B;
        let offset = |e: &SqlExpr| match &e.kind {
            ExprKind::Value(v) if matches!(&v.value, Value::Number(_)) => {
                v.value.to_string().parse::<u64>().map_err(|_| {
                    exn::Exn::new(SqlError::invalid_sql(
                        "Window offset requires an unsigned integer",
                    ))
                })
            }
            _ => Err(exn::Exn::new(SqlError::invalid_sql(
                "Window offset requires an unsigned integer",
            ))),
        };
        Ok(match b {
            B::CurrentRow => WindowFrameBound::CurrentRow,
            B::Preceding(None) => WindowFrameBound::UnboundedPreceding,
            B::Following(None) => WindowFrameBound::UnboundedFollowing,
            B::Preceding(Some(e)) | B::Following(Some(e)) if units == WindowFrameUnits::Range => {
                let n = if let Ok(super::interval::Operand::Width(width)) =
                    binder.additive_operand(e, &BindScope::default(), &SelectAliases::default())
                {
                    width.eval_range_offset()?
                } else {
                    let value = binder
                        .bind_expr(e, &BindScope::default())
                        .ok()
                        .and_then(|expr| {
                            goose_function::FuncRegistry::get().eval_constant_expr(&expr)
                        })
                        .ok_or_else(|| {
                            SqlError::invalid_sql(
                                "RANGE offset must be a numeric or interval constant",
                            )
                        })?;
                    goose_ir::RangeOffset::new(&value).map_err(SqlError::from)?
                };
                if matches!(b, B::Preceding(_)) {
                    WindowFrameBound::RangePreceding(n)
                } else {
                    WindowFrameBound::RangeFollowing(n)
                }
            }
            B::Preceding(Some(e)) => WindowFrameBound::Preceding(offset(e)?),
            B::Following(Some(e)) => WindowFrameBound::Following(offset(e)?),
        })
    };
    let frame = WindowFrame {
        units,
        start: bound(&frame.start_bound)?,
        end: frame
            .end_bound
            .as_ref()
            .map(bound)
            .transpose()?
            .unwrap_or(WindowFrameBound::CurrentRow),
    };
    frame.validate().map_err(SqlError::from)?;
    Ok(frame)
}

type NamedWindows = std::collections::HashMap<String, ast::WindowSpec>;

fn lookup_window<'a>(
    windows: &'a NamedWindows,
    name: &ast::Ident,
) -> exn::Result<&'a ast::WindowSpec, SqlError> {
    windows
        .get(&crate::binder::declared_name(name))
        .ok_or_else(|| SqlError::invalid_sql(format!("Unknown window '{name}'")).into())
}

fn extend_window(
    windows: &NamedWindows,
    spec: &ast::WindowSpec,
) -> exn::Result<ast::WindowSpec, SqlError> {
    let Some(name) = &spec.window_name else {
        return Ok(spec.clone());
    };
    let parent = lookup_window(windows, name)?;
    if !spec.partition_by.is_empty()
        || !spec.order_by.is_empty() && !parent.order_by.is_empty()
        || parent.window_frame.is_some()
    {
        exn::bail!(SqlError::invalid_sql(format!(
            "Cannot override clauses of window '{name}'"
        )));
    }
    let mut result = parent.clone();
    if !spec.order_by.is_empty() {
        result.order_by.clone_from(&spec.order_by);
    }
    result.window_frame.clone_from(&spec.window_frame);
    Ok(result)
}

pub(in crate::binder) fn resolve_named_windows(
    defs: &[ast::NamedWindowDefinition],
) -> exn::Result<NamedWindows, SqlError> {
    let mut definitions = std::collections::HashMap::new();
    let mut windows = NamedWindows::new();
    for ast::NamedWindowDefinition(name, body) in defs {
        if definitions
            .insert(crate::binder::declared_name(name), body)
            .is_some()
        {
            exn::bail!(SqlError::invalid_sql(format!("Duplicate window '{name}'")));
        }
    }
    for ast::NamedWindowDefinition(name, _) in defs {
        let mut current = crate::binder::declared_name(name);
        let mut chain = Vec::new();
        let mut visiting = std::collections::HashSet::new();
        while !windows.contains_key(&current) {
            if !visiting.insert(current.clone()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Cyclic window reference '{current}'"
                )));
            }
            let body = definitions
                .get(&current)
                .ok_or_else(|| SqlError::invalid_sql(format!("Unknown window '{current}'")))?;
            let parent = match body {
                ast::WindowType::WindowSpec(spec) => spec.window_name.as_ref(),
                ast::WindowType::NamedWindow(parent) => Some(parent),
            };
            chain.push((current, *body));
            let Some(parent) = parent else { break };
            current = crate::binder::declared_name(parent);
        }
        for (name, body) in chain.into_iter().rev() {
            let spec = match body {
                ast::WindowType::WindowSpec(spec) => extend_window(&windows, spec)?,
                ast::WindowType::NamedWindow(parent) => lookup_window(&windows, parent)?.clone(),
            };
            windows.insert(name, spec);
        }
    }
    Ok(windows)
}
