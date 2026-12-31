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

use goose_function::FuncRegistry;
use goose_function::ScalarFuncEntry;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::FrameBound;
use goose_ir::RangeOffset;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::UntypedSortExpr;
use goose_ir::UntypedWindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFunc;

use crate::binder::SqlBinder;
use crate::binder::expr::SelectAliases;
use crate::binder::expr::ensure_arity_untyped;
use crate::binder::expr::object_name_str;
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

struct CallInput<'a> {
    args: &'a [FunctionArg],
    distinct: bool,
    ignore_nulls: bool,
}

struct AggregateModifiers<'a> {
    limit: Option<u64>,
    order_by: Option<&'a [ast::OrderByExpr]>,
}

#[derive(Clone, Copy)]
struct BindContext<'a> {
    scope: &'a BindScope,
    aliases: &'a SelectAliases,
}

impl SqlBinder<'_> {
    pub(crate) fn lower_function(
        &self,
        func: &Function,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let raw_fname = object_name_str(&func.name).to_ascii_uppercase();
        let fname = match func.name.0.as_slice() {
            [schema_id, fn_id] if schema_id.value.eq_ignore_ascii_case("pg_catalog") => {
                fn_id.value.to_ascii_uppercase()
            }
            _ => raw_fname,
        };
        let count_if = fname == "COUNT_IF";
        let count_distinct = fname == "COUNT_DISTINCT";
        let aggregate = if count_if || count_distinct {
            Some(AggFunc::Count)
        } else {
            FuncRegistry::get()
                .lookup_sql_aggregate(&fname)
                .map(|desc| desc.func)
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
        let (args_list, mut distinct) = match &func.args {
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
                if count_distinct && al.duplicate_treatment.is_some() {
                    exn::bail!(SqlError::invalid_sql(
                        "COUNT_DISTINCT does not accept ALL or DISTINCT"
                    ));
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
        if count_distinct {
            if args_list.len() != 1
                || matches!(args_list, [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)])
            {
                exn::bail!(SqlError::invalid_sql("COUNT_DISTINCT expects one argument"));
            }
            distinct = true;
        }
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
                FuncRegistry::get()
                    .lookup_sql_window(&fname)
                    .is_some_and(|desc| desc.func.supports_null_treatment())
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
            // Preserve the existing rejection of generic TRY for builtin SQL.
            if self.provider.udf_registry().is_some_and(|r| !r.is_empty())
                && !distinct
                && func.over.is_none()
                && func.filter.is_none()
                && matches!(args_list, [FunctionArg::Unnamed(FunctionArgExpr::Expr(_))])
            {
                let args = self.lower_fn_args(args_list, scope, aliases)?;
                let schema = self.schema_with_specials(&scope.schema());
                let arg = goose_function::type_check(
                    args.into_iter().next().expect("one argument"),
                    &schema,
                )
                .map_err(SqlError::from_function)?;
                if arg.contains_external() {
                    return Ok(UntypedExpr::Try(Box::new(arg.into())));
                }
            }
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
            let display = crate::binder::expr::SelectSpecials::grouping_display_name(&typed);
            let id = goose_ir::next_column_id();
            self.specials.borrow_mut().groupings.insert(id, typed);
            return Ok(UntypedExpr::Column {
                id,
                qualifier: None,
                name: display,
            });
        }
        let ctx = BindContext { scope, aliases };
        let input = CallInput {
            args: args_list,
            distinct,
            ignore_nulls,
        };
        if count_if {
            return self.lower_count_if(func, input, ctx);
        }
        if let Some(over) = &func.over {
            return self.lower_window_function(func, &fname, input, over, None, ctx);
        }
        if let Some(kind) = aggregate {
            return self.lower_aggregate_function(
                func,
                &fname,
                kind,
                input,
                AggregateModifiers {
                    limit,
                    order_by: clause_order_by,
                },
                ctx,
            );
        }
        self.lower_scalar_function(&fname, args_list, ctx)
    }

    /// `COUNT_IF(p)` is `COUNT(*) FILTER (WHERE p)`: it counts the rows where `p` is true.
    /// An explicit FILTER selects rows before the argument can raise an error.
    /// Both aggregate and window forms count only rows where both predicates are true.
    fn lower_count_if(
        &self,
        func: &Function,
        input: CallInput<'_>,
        ctx: BindContext<'_>,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = input.args else {
            exn::bail!(SqlError::invalid_sql(
                "COUNT_IF expects one Boolean argument"
            ));
        };
        if input.distinct {
            exn::bail!(SqlError::invalid_sql("COUNT_IF does not accept DISTINCT"));
        }
        let predicate = Self::locate_operand(self.lower_expr(arg, ctx.scope, ctx.aliases)?, arg);
        let schema = self.schema_with_specials(&ctx.scope.schema());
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
        let count_input = CallInput {
            args: &star,
            distinct: false,
            ignore_nulls: false,
        };
        if let Some(over) = &func.over {
            return self.lower_window_function(
                func,
                "COUNT",
                count_input,
                over,
                Some((predicate, checked.is_infallible())),
                ctx,
            );
        }
        let mut count = self.lower_aggregate_function(
            func,
            "COUNT",
            AggFunc::Count,
            count_input,
            AggregateModifiers {
                limit: None,
                order_by: None,
            },
            ctx,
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

    fn lower_window_function(
        &self,
        func: &Function,
        fname: &str,
        input: CallInput<'_>,
        over: &ast::WindowType,
        extra_filter: Option<(UntypedExpr, bool)>,
        ctx: BindContext<'_>,
    ) -> exn::Result<UntypedExpr, SqlError> {
        if input.distinct {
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
        let kind = FuncRegistry::get()
            .lookup_sql_window(fname)
            .map(|desc| desc.func)
            .ok_or_else(|| SqlError::invalid_sql(format!("Unsupported window function {fname}")))?;
        let args = if kind == WindowFunc::Count
            && (input.args.is_empty()
                || matches!(
                    input.args,
                    [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
                )) {
            Vec::new()
        } else {
            let args = self.lower_fn_args(input.args, ctx.scope, ctx.aliases)?;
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
            .map(|e| self.lower_expr(e, ctx.scope, ctx.aliases))
            .collect::<Result<Vec<_>, _>>()?;
        let mut order_by = Vec::with_capacity(spec.order_by.len());
        for s in &spec.order_by {
            order_by.push(UntypedSortExpr {
                expr: self.lower_expr(&s.expr, ctx.scope, ctx.aliases)?,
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
            .map(|p| self.lower_expr(p, ctx.scope, ctx.aliases).map(Box::new))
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
            ignore_nulls: input.ignore_nulls,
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
        let schema = self.schema_with_specials(&ctx.scope.schema());
        let typed =
            goose_function::type_check_window(w, &schema).map_err(SqlError::from_function)?;
        let wid = goose_ir::next_column_id();
        let display = crate::binder::expr::display::format_window_function(func);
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

    fn lower_aggregate_function(
        &self,
        func: &Function,
        fname: &str,
        kind: AggFunc,
        input: CallInput<'_>,
        mods: AggregateModifiers<'_>,
        ctx: BindContext<'_>,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let mut args = if kind == AggFunc::Count
            && !input.distinct
            && (input.args.is_empty()
                || matches!(
                    input.args,
                    [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
                )) {
            Vec::new()
        } else {
            if kind == AggFunc::Count && input.args.is_empty() {
                exn::bail!(SqlError::invalid_sql(
                    "COUNT(DISTINCT ...) expects one argument"
                ));
            }
            self.lower_fn_args(input.args, ctx.scope, ctx.aliases)?
        };
        let mut order_by = Vec::new();
        if matches!(fname, "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE") {
            let [sort] = func.within_group.as_slice() else {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{fname} requires a single WITHIN GROUP order key"
                )));
            };
            let key = self.lower_expr(&sort.expr, ctx.scope, ctx.aliases)?;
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
            .map(|p| self.lower_expr(p, ctx.scope, ctx.aliases).map(Box::new))
            .transpose()?;
        if let Some(keys) = mods.order_by {
            for key in keys {
                order_by.push(UntypedSortExpr {
                    expr: self.lower_expr(&key.expr, ctx.scope, ctx.aliases)?,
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
            distinct: input.distinct,
            ignore_nulls: input.ignore_nulls,
            limit: mods.limit,
            filter,
        })
    }

    fn lower_scalar_function(
        &self,
        fname: &str,
        args_list: &[FunctionArg],
        ctx: BindContext<'_>,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let (scope, aliases) = (ctx.scope, ctx.aliases);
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
        if fname == "ARRAY" {
            let args = self.lower_fn_args(args_list, scope, aliases)?;
            return Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::MakeArray,
                args,
            });
        }
        if matches!(fname, "CURRENT_DATABASE" | "CURRENT_CATALOG") {
            ensure_arity_untyped(fname, &self.lower_fn_args(args_list, scope, aliases)?, 0)?;
            self.session_dependent.set(true);
            return Ok(UntypedExpr::Literal(ScalarValue::Utf8(
                self.provider.current_database(),
            )));
        }
        if matches!(fname, "CURRENT_USER" | "SESSION_USER" | "USER") {
            ensure_arity_untyped(fname, &self.lower_fn_args(args_list, scope, aliases)?, 0)?;
            self.session_dependent.set(true);
            return Ok(UntypedExpr::Literal(ScalarValue::Utf8(
                self.current_user.clone(),
            )));
        }
        if fname == "VERSION" {
            ensure_arity_untyped(fname, &self.lower_fn_args(args_list, scope, aliases)?, 0)?;
            self.session_dependent.set(true);
            return Ok(UntypedExpr::Literal(ScalarValue::Utf8(
                self.provider.server_version(),
            )));
        }
        if fname == "CURRENT_SCHEMA" {
            ensure_arity_untyped(fname, &self.lower_fn_args(args_list, scope, aliases)?, 0)?;
            self.session_dependent.set(true);
            return Ok(UntypedExpr::Literal(ScalarValue::Utf8(
                self.provider.current_schema(),
            )));
        }
        if fname == "CURRENT_SCHEMAS" {
            self.session_dependent.set(true);
            let mut bound_args = self.lower_fn_args(args_list, scope, aliases)?;
            for (arg, source) in bound_args.iter_mut().zip(args_list) {
                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = source {
                    *arg = Self::locate_operand(arg.take(), expr);
                }
            }
            ensure_arity_untyped(fname, &bound_args, 1)?;
            let include_implicit = bound_args.pop().expect("checked arity 1");
            let active_schema = self.provider.current_schema();
            let with_implicit = UntypedExpr::ScalarFunction {
                func: ScalarFunc::MakeArray,
                args: vec![
                    UntypedExpr::Literal(ScalarValue::Utf8("pg_catalog".to_owned())),
                    UntypedExpr::Literal(ScalarValue::Utf8(active_schema.clone())),
                ],
            };
            let explicit_only = UntypedExpr::ScalarFunction {
                func: ScalarFunc::MakeArray,
                args: vec![UntypedExpr::Literal(ScalarValue::Utf8(active_schema))],
            };
            return Ok(UntypedExpr::Case {
                operand: None,
                when_then: vec![
                    (include_implicit.clone(), with_implicit),
                    (
                        UntypedExpr::UnaryExpr {
                            op: UnaryOp::Not,
                            expr: Box::new(include_implicit),
                        },
                        explicit_only,
                    ),
                ],
                else_expr: Some(Box::new(UntypedExpr::Cast {
                    expr: Box::new(UntypedExpr::Literal(ScalarValue::Null(DataType::Null))),
                    data_type: DataType::Variant,
                })),
            });
        }
        if fname == "CURRENT_SETTING" {
            return self.lower_current_setting(args_list, scope, aliases);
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
            let mut args = vec![
                UntypedExpr::Literal(ScalarValue::Utf8(
                    crate::binder::expr::unit_name(unit).to_owned(),
                )),
                count,
            ];
            args.extend(self.lower_fn_args(tail, scope, aliases)?);
            if tail.len() == 1 {
                args.push(UntypedExpr::Literal(ScalarValue::TimestampMicros(0)));
            }
            return Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::DateBin,
                args,
            });
        }
        let entry = FuncRegistry::get().lookup_sql_scalar(fname);
        if entry.is_none() && !matches!(fname, "IF" | "MOD") {
            if let Some(registry) = self.provider.udf_registry()
                && let Some(id) = registry.sql_binding(fname)
            {
                let args = self.lower_fn_args(args_list, scope, aliases)?;
                let schema = self.schema_with_specials(&scope.schema());
                // Window and aggregate special forms may type-check operands during lowering.
                let call = UntypedExpr::ExternalScalar {
                    id: id.clone(),
                    args,
                };
                return goose_function::type_check_with(call, &schema, registry)
                    .map(UntypedExpr::from)
                    .map_err(SqlError::from_function);
            }
            exn::bail!(SqlError::invalid_sql(unsupported_sql_function_message(
                fname,
                args_list.len()
            )));
        }
        if entry.is_some_and(|e| e.func == ScalarFunc::DateAdd)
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
        if fname == "IF" || entry.is_some_and(ScalarFuncEntry::needs_argument_spans) {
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
            _ => {
                let entry = entry.ok_or_else(|| {
                    SqlError::invalid_sql(unsupported_sql_function_message(fname, args_list.len()))
                })?;
                if let Some(expected) = entry.sig.fixed_arity() {
                    ensure_arity_untyped(fname, &bound_args, expected)?;
                }
                Ok(UntypedExpr::ScalarFunction {
                    func: entry.func,
                    args: bound_args,
                })
            }
        }
    }

    fn lower_current_setting(
        &self,
        args_list: &[FunctionArg],
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let mut bound_args = self.lower_fn_args(args_list, scope, aliases)?;
        if !(1..=2).contains(&bound_args.len()) {
            exn::bail!(SqlError::invalid_sql(
                "CURRENT_SETTING expects 1 or 2 arguments"
            ));
        }
        for (arg, source) in bound_args.iter_mut().zip(args_list) {
            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = source {
                *arg = Self::locate_operand(arg.take(), expr);
            }
        }
        let missing_ok_arg = (bound_args.len() == 2).then(|| bound_args.pop().expect("2nd arg"));
        let name_arg = bound_args.pop().expect("1st arg");

        // Type-check `LOWER(name_arg)` (accepts only `Utf8` / `Null -> Utf8`) and optional
        // `NOT missing_ok_arg` (accepts only `Boolean` / `Null -> Boolean`) upfront so type
        // errors surface immediately with spans and constant calls fold at bind time.
        let check_schema = self.schema_with_specials(&scope.schema());
        let lower_name_untyped = UntypedExpr::ScalarFunction {
            func: ScalarFunc::Lower,
            args: vec![name_arg.clone()],
        };
        let _ = goose_function::type_check(lower_name_untyped.clone(), &check_schema)
            .map_err(SqlError::from_function)?;
        let typed_name = goose_function::type_check(name_arg.clone(), &check_schema)
            .map_err(SqlError::from_function)?;
        let typed_missing_ok = match &missing_ok_arg {
            Some(flag) => {
                let _ = goose_function::type_check(
                    UntypedExpr::UnaryExpr {
                        op: UnaryOp::Not,
                        expr: Box::new(flag.clone()),
                    },
                    &check_schema,
                )
                .map_err(SqlError::from_function)?;
                Some(
                    goose_function::type_check(flag.clone(), &check_schema)
                        .map_err(SqlError::from_function)?,
                )
            }
            None => None,
        };

        self.session_dependent.set(true);
        let active_schema = self.provider.current_schema();
        let session_settings = self.provider.current_settings();
        let read_only = self.provider.is_session_read_only();
        let timeout_ms = self.provider.session_timeout_ms();

        let const_name = FuncRegistry::get().eval_constant_expr(&typed_name);
        let const_missing_ok = match &typed_missing_ok {
            Some(expr) => FuncRegistry::get().eval_constant_expr(expr),
            None => Some(ScalarValue::Boolean(false)),
        };

        let null_utf8 = || UntypedExpr::Cast {
            expr: Box::new(UntypedExpr::Literal(ScalarValue::Null(DataType::Null))),
            data_type: DataType::Utf8,
        };

        if let (Some(name_val), Some(flag_val)) = (const_name, const_missing_ok) {
            if matches!(name_val, ScalarValue::Null(_)) || matches!(flag_val, ScalarValue::Null(_))
            {
                return Ok(null_utf8());
            }
            let ScalarValue::Utf8(raw_name) = name_val else {
                exn::bail!(SqlError::type_mismatch(
                    "CURRENT_SETTING setting name must be VARCHAR"
                ));
            };
            let ScalarValue::Boolean(missing_ok) = flag_val else {
                exn::bail!(SqlError::type_mismatch(
                    "CURRENT_SETTING missing_ok must be BOOLEAN"
                ));
            };
            return match goose_function::resolve_current_setting(
                &raw_name,
                &session_settings,
                &active_schema,
                read_only,
                timeout_ms,
            ) {
                Some(value) => Ok(UntypedExpr::Literal(ScalarValue::Utf8(value))),
                None if missing_ok => Ok(null_utf8()),
                None => exn::bail!(SqlError::invalid_sql(format!(
                    "Unrecognized configuration parameter '{raw_name}'"
                ))),
            };
        }

        // Dynamic expression fallback: evaluate row-by-row over the merged session setting table.
        let mut when_then = Vec::new();
        let name_is_null = UntypedExpr::IsNull(Box::new(lower_name_untyped.clone()));
        let null_guard = match &missing_ok_arg {
            Some(flag) => UntypedExpr::BinaryExpr {
                left: Box::new(name_is_null),
                op: BinaryOp::Or,
                right: Box::new(UntypedExpr::IsNull(Box::new(UntypedExpr::UnaryExpr {
                    op: UnaryOp::Not,
                    expr: Box::new(flag.clone()),
                }))),
            },
            None => name_is_null,
        };
        when_then.push((null_guard, null_utf8()));
        for (key_lower, val) in goose_function::merged_current_settings(
            &session_settings,
            &active_schema,
            read_only,
            timeout_ms,
        ) {
            when_then.push((
                UntypedExpr::BinaryExpr {
                    left: Box::new(lower_name_untyped.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(UntypedExpr::Literal(ScalarValue::Utf8(key_lower))),
                },
                UntypedExpr::Literal(ScalarValue::Utf8(val)),
            ));
        }
        let fail_unrecognized = UntypedExpr::Cast {
            expr: Box::new(UntypedExpr::Cast {
                expr: Box::new(UntypedExpr::ScalarFunction {
                    func: ScalarFunc::ConcatStrict,
                    args: vec![
                        UntypedExpr::Literal(ScalarValue::Utf8(
                            "Unrecognized configuration parameter: ".to_owned(),
                        )),
                        name_arg,
                    ],
                }),
                data_type: DataType::Int64,
            }),
            data_type: DataType::Utf8,
        };
        let else_branch = match missing_ok_arg {
            Some(flag) => UntypedExpr::Case {
                operand: None,
                when_then: vec![(flag, null_utf8())],
                else_expr: Some(Box::new(fail_unrecognized)),
            },
            None => fail_unrecognized,
        };
        Ok(UntypedExpr::Case {
            operand: None,
            when_then,
            else_expr: Some(Box::new(else_branch)),
        })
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

fn unsupported_function_hint(fname: &str, arg_count: usize) -> Option<&'static str> {
    match (fname, arg_count) {
        ("LIST_CONTAINS", _) => Some("Use ARRAY_CONTAINS(array, element) instead"),
        ("EPOCH", _) => Some("Use EXTRACT(EPOCH FROM value) or EPOCH_MS(value) instead"),
        ("QUANTILE_CONT", _) => {
            Some("Use PERCENTILE_CONT(fraction) WITHIN GROUP (ORDER BY expr) instead")
        }
        ("JSON_EXTRACT_STRING" | "JSON_EXTRACT_SCALAR", _) => {
            Some("Use CAST(JSON_EXTRACT(variant, path) AS TEXT) instead")
        }
        ("BIT_AND", 1) => Some("Use BIT_AND_AGG(expr) for bitwise aggregation"),
        ("BIT_OR", 1) => Some("Use BIT_OR_AGG(expr) for bitwise aggregation"),
        ("BIT_XOR", 1) => Some("Use BIT_XOR_AGG(expr) for bitwise aggregation"),
        _ => None,
    }
}

fn unsupported_sql_function_message(fname: &str, arg_count: usize) -> String {
    if let Some(hint) = unsupported_function_hint(fname, arg_count) {
        return format!("Unsupported SQL function: {fname}. {hint}");
    }
    let mut message = format!("Unsupported SQL function: {fname}");
    if let Some(candidate) = suggest_sql_function(fname) {
        message.push_str(&format!(". Did you mean '{candidate}'?"));
    }
    message
}

fn suggest_sql_function(name: &str) -> Option<&'static str> {
    use goose_function::registry::SYNTAX_SQL_FUNCTIONS;
    let registered = FuncRegistry::get()
        .sql_function_names()
        .filter(|candidate| {
            candidate
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        });
    goose_parser::suggest_similar(name, registered.chain(SYNTAX_SQL_FUNCTIONS.iter().copied()))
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
    let bind_bound = |b: &ast::WindowFrameBound,
                      parse: &dyn Fn(&SqlExpr) -> exn::Result<u64, SqlError>|
     -> exn::Result<FrameBound<u64>, SqlError> {
        Ok(match b {
            ast::WindowFrameBound::CurrentRow => FrameBound::CurrentRow,
            ast::WindowFrameBound::Preceding(None) => FrameBound::UnboundedPreceding,
            ast::WindowFrameBound::Following(None) => FrameBound::UnboundedFollowing,
            ast::WindowFrameBound::Preceding(Some(e)) => FrameBound::Preceding(parse(e)?),
            ast::WindowFrameBound::Following(Some(e)) => FrameBound::Following(parse(e)?),
        })
    };
    let bind_range_bound =
        |b: &ast::WindowFrameBound| -> exn::Result<FrameBound<RangeOffset>, SqlError> {
            let parse_offset = |e: &SqlExpr| -> exn::Result<RangeOffset, SqlError> {
                if let Ok(crate::binder::expr::interval::Operand::Width(width)) =
                    binder.additive_operand(e, &BindScope::default(), &SelectAliases::default())
                {
                    width.eval_range_offset()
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
                    RangeOffset::new(&value)
                        .map_err(SqlError::from)
                        .map_err(Into::into)
                }
            };
            Ok(match b {
                ast::WindowFrameBound::CurrentRow => FrameBound::CurrentRow,
                ast::WindowFrameBound::Preceding(None) => FrameBound::UnboundedPreceding,
                ast::WindowFrameBound::Following(None) => FrameBound::UnboundedFollowing,
                ast::WindowFrameBound::Preceding(Some(e)) => {
                    FrameBound::Preceding(parse_offset(e)?)
                }
                ast::WindowFrameBound::Following(Some(e)) => {
                    FrameBound::Following(parse_offset(e)?)
                }
            })
        };
    let parse_rows_offset = |e: &SqlExpr| {
        let invalid = || SqlError::invalid_sql("Window offset requires an unsigned integer");
        let ExprKind::Value(v) = &e.kind else {
            exn::bail!(invalid())
        };
        match &v.value {
            Value::Placeholder(token) => binder.integer_parameter(token, e.span),
            Value::Number(n) => n.parse().map_err(|_| invalid().into()),
            _ => Err(invalid().into()),
        }
    };
    let frame = match frame.units {
        ast::WindowFrameUnits::Rows => WindowFrame::Rows {
            start: bind_bound(&frame.start_bound, &parse_rows_offset)?,
            end: frame
                .end_bound
                .as_ref()
                .map(|b| bind_bound(b, &parse_rows_offset))
                .transpose()?
                .unwrap_or(FrameBound::CurrentRow),
        },
        ast::WindowFrameUnits::Range => WindowFrame::Range {
            start: bind_range_bound(&frame.start_bound)?,
            end: frame
                .end_bound
                .as_ref()
                .map(bind_range_bound)
                .transpose()?
                .unwrap_or(FrameBound::CurrentRow),
        },
        ast::WindowFrameUnits::Groups => {
            exn::bail!(SqlError::invalid_sql(
                "GROUPS window frames are not supported"
            ));
        }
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

pub(crate) fn resolve_named_windows(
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
