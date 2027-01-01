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

//! Unified [`FuncRegistry`] backed by a static `OnceLock` singleton.
//!
//! Single source of truth for:
//! - Function/operator signatures, SQL aliases, arity, coercion, fallibility, and dictionary policy
//! - Active-lane-aware vectorized evaluation over `goose-vector`
//! - Co-located `eval_range` zone-map interval propagation
//! - 1-row constant folding and reference-oracle scalar evaluation
//! - Aggregate and window descriptors (including partial state schemas)

mod builtins;
mod special;

use std::collections::HashMap;
use std::sync::OnceLock;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::WindowFunc;
use goose_vector::DataRange;
use goose_vector::DictionaryVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
pub use special::nullif_keep;
use stacksafe::stacksafe;

use crate::aggr::AggregateDescriptor;
use crate::aggr::WindowDescriptor;
use crate::error::FunctionError;
use crate::kernels;
use crate::temporal::interval;

/// Signature metadata for a registered function or operator.
#[derive(Debug, Clone)]
pub struct FunctionSig {
    pub name: &'static str,
    pub min_args: usize,
    pub max_args: Option<usize>,
    pub fallible: bool,
}

impl FunctionSig {
    /// Returns whether `count` falls within `[min_args, max_args]`.
    pub const fn accepts_arity(&self, count: usize) -> bool {
        count >= self.min_args
            && match self.max_args {
                Some(max) => count <= max,
                None => true,
            }
    }

    /// Returns `Some(n)` when the function accepts an exact fixed number of arguments.
    pub const fn fixed_arity(&self) -> Option<usize> {
        match self.max_args {
            Some(max) if max == self.min_args => Some(max),
            _ => None,
        }
    }
}

/// Dictionary-preserving evaluation policy for a scalar function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DictPolicy {
    /// Flatten or delegate to the kernel's own input handling.
    Never,
    /// Maps a NULL first argument to NULL; eligible whenever remaining arguments
    /// are non-null constants and dictionary reuse meets the density threshold.
    Strict,
    /// Eligible only when the dictionary carries no outer NULL bitmap
    /// (for example `CONCAT`, which treats NULL as an empty string).
    IfNoNulls,
}

pub(crate) type ScalarEvalFn = fn(
    &[&Vector],
    Option<&SelectivityVector>,
    &DataType,
    usize,
) -> exn::Result<Vector, FunctionError>;

pub(crate) type ScalarRangeFn = fn(&[&DataRange], &DataType) -> Option<DataRange>;

pub(crate) type BinaryEvalFn = fn(
    BinaryOp,
    &Vector,
    &Vector,
    Option<&SelectivityVector>,
    &DataType,
) -> exn::Result<Vector, FunctionError>;

pub(crate) type BinaryRangeFn =
    fn(BinaryOp, &DataRange, &DataRange, &DataType) -> Option<DataRange>;

pub(crate) type UnaryEvalFn = fn(
    UnaryOp,
    &Vector,
    Option<&SelectivityVector>,
    &DataType,
) -> exn::Result<Vector, FunctionError>;

pub(crate) type UnaryRangeFn = fn(UnaryOp, &DataRange, &DataType) -> Option<DataRange>;

#[derive(Clone, Copy)]
pub(crate) enum ArgumentType {
    Text,
    BigInt,
    Double,
    Temporal,
    // These functions preserve an untyped NULL instead of inserting a cast.
    NullableText,
    TextUnlessBinary,
    NullableBigInt,
    NullableDate,
    NullableVariant,
}

#[derive(Clone, Copy)]
pub(crate) enum ScalarArguments {
    /// Use the last position for remaining arguments of a variadic function.
    Coerce(&'static [ArgumentType]),
    Any,
    StringConcat,
    Overloads {
        signatures: &'static [&'static [DataType]],
        null_defaults: &'static [DataType],
    },
    Numeric,
    Common,
    NullIf,
    Round,
    Series,
    JsonScalar,
    ParseJson,
    Subscript,
    Map,
    Array,
    Priority,
    ConvertTimezone,
    ToTimestamp,
    JsonObject,
    JsonSet,
    JsonRemove,
    StrictVariant,
    ArrayLookup,
    ArraySort,
    ArrayToString,
    QuantifiedArray,
    CurrentSetting,
}

pub struct ScalarFuncEntry {
    pub func: ScalarFunc,
    pub(crate) arguments: ScalarArguments,
    pub sig: FunctionSig,
    pub sql_callable: bool,
    pub aliases: &'static [&'static str],
    pub dict_policy: DictPolicy,
    pub eval: ScalarEvalFn,
    pub eval_range: ScalarRangeFn,
}

impl ScalarFuncEntry {
    /// Each eligible function maps a NULL first argument to NULL, and the
    /// remaining arguments must be constant. Predicates keep their bitmap
    /// output so filters can consume it directly. Cheap length kernels keep
    /// their flat output and avoid the extra pass over the codes.
    pub fn eval_dictionary(
        &self,
        dict: &DictionaryVector,
        rest: &[&Vector],
        active: Option<&SelectivityVector>,
        out: &DataType,
    ) -> exn::Result<Option<Vector>, FunctionError> {
        self.eval_dictionary_inner(dict, rest, active, out, true)
    }

    /// Evaluate directly on dictionary values whenever any entry is reused
    /// (`count < rows`), independent of the half-density threshold. Used on
    /// bounded-memory retry slices to prevent flattening amplification.
    pub fn eval_dictionary_any_density(
        &self,
        dict: &DictionaryVector,
        rest: &[&Vector],
        active: Option<&SelectivityVector>,
        out: &DataType,
    ) -> exn::Result<Option<Vector>, FunctionError> {
        self.eval_dictionary_inner(dict, rest, active, out, false)
    }

    fn eval_dictionary_inner(
        &self,
        dict: &DictionaryVector,
        rest: &[&Vector],
        active: Option<&SelectivityVector>,
        out: &DataType,
        require_half_density: bool,
    ) -> exn::Result<Option<Vector>, FunctionError> {
        let count = dict.values.len();
        let rows = active.map_or_else(|| dict.indices.len(), SelectivityVector::active_count);
        let too_dense = if require_half_density {
            count > rows / 2
        } else {
            count >= rows
        };
        let eligible = match self.dict_policy {
            DictPolicy::Never => false,
            DictPolicy::Strict => true,
            DictPolicy::IfNoNulls => dict.nulls.is_none(),
        };
        // Require at least two rows per entry by default to amortize marking the
        // used codes and reading the result through a level of indirection.
        if count == 0
            || too_dense
            || !eligible
            || !rest
                .iter()
                .all(|v| matches!(v, Vector::Constant(c) if c.len >= count && !c.value().is_null()))
        {
            return Ok(None);
        }
        let mask = active.and_then(SelectivityVector::bitmap);
        let bitmap_bytes = |n: usize| n.div_ceil(64) * size_of::<u64>();
        let mut validity = EvalScratchGuard::default();
        if dict.nulls.is_some() && mask.is_some() {
            validity
                .try_reserve_total(bitmap_bytes(dict.indices.len()))
                .map_err(FunctionError::from_vector)?;
        }
        let mut codes = EvalScratchGuard::default();
        codes
            .try_reserve_total(bitmap_bytes(count))
            .map_err(FunctionError::from_vector)?;
        let (valid, used) = dict.active_codes(mask);
        let used = SelectivityVector::from_bitmap(used);
        if used.is_all_selected() {
            drop(codes);
        }
        let selection = (!used.is_all_selected()).then_some(&used);
        let input_vec = dict.values.to_vector();
        let input = &input_vec;
        // On recoverable error, let the ordinary evaluator report the first failing input
        // row (physical dictionary order need not match logical row order). Non-recoverable
        // errors such as `MemoryLimitExceeded` propagate immediately without flattening.
        let mark = goose_vector::eval_memory::held_bytes();
        let eval_res = if rest.is_empty() {
            (self.eval)(&[input], selection, out, count)
        } else if matches!(
            self.func,
            ScalarFunc::Concat | ScalarFunc::ConcatStrict | ScalarFunc::ConcatWs
        ) {
            // The density check above guarantees every broadcast has at least
            // count rows. The concat kernel reads only those rows.
            let args: Vec<_> = std::iter::once(input).chain(rest.iter().copied()).collect();
            (self.eval)(&args, selection, out, count)
        } else {
            let constants: Vec<_> = rest.iter().map(|v| v.slice(0, count)).collect();
            let args: Vec<_> = std::iter::once(input).chain(&constants).collect();
            (self.eval)(&args, selection, out, count)
        };
        let values = match eval_res {
            Ok(v) => v,
            Err(err) if !err.code.is_try_recoverable() => return Err(err),
            Err(_) => {
                let now = goose_vector::eval_memory::held_bytes();
                goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(mark));
                return Ok(None);
            }
        };
        validity.transfer_to_scope();
        let out_vec = Vector::from_dictionary(dict.indices.clone(), values, valid)
            .map_err(FunctionError::from_vector)?;
        Ok(Some(out_vec))
    }

    /// Preserve the SQL argument spans used by common-type and overload diagnostics.
    pub fn needs_argument_spans(&self) -> bool {
        matches!(
            self.arguments,
            ScalarArguments::Common
                | ScalarArguments::StringConcat
                | ScalarArguments::Overloads { .. }
        )
    }

    /// Whether evaluation reads host entropy or wall clock rather than pure input columns.
    #[inline]
    pub const fn uses_host(&self) -> bool {
        matches!(
            self.func,
            ScalarFunc::Uuid | ScalarFunc::UuidV7 | ScalarFunc::Random
        )
    }

    /// Evaluates this scalar entry against an explicit [`goose_ir::GlobalContext`].
    pub fn eval_for_host(
        &self,
        host: &goose_ir::GlobalContext,
        args: &[&Vector],
        active: Option<&SelectivityVector>,
        out: &DataType,
        len: usize,
    ) -> exn::Result<Vector, FunctionError> {
        match self.func {
            ScalarFunc::Uuid => crate::crypto::eval_uuid_for_host(host, active, len),
            ScalarFunc::UuidV7 => crate::crypto::eval_uuid_v7_for_host(host, active, len),
            ScalarFunc::Random => Ok(crate::math::eval_random_for_host(host, active, len)),
            _ => (self.eval)(args, active, out, len),
        }
    }
}

pub struct BinaryOpEntry {
    pub op: BinaryOp,
    pub sig: FunctionSig,
    pub eval: BinaryEvalFn,
    pub eval_range: BinaryRangeFn,
}

pub struct UnaryOpEntry {
    pub op: UnaryOp,
    pub sig: FunctionSig,
    pub eval: UnaryEvalFn,
    pub eval_range: UnaryRangeFn,
}

pub struct FuncRegistry {
    pub(crate) scalars: HashMap<ScalarFunc, ScalarFuncEntry>,
    pub(crate) sql_scalar_names: HashMap<&'static str, ScalarFunc>,
    pub(crate) binaries: HashMap<BinaryOp, BinaryOpEntry>,
    pub(crate) unaries: HashMap<UnaryOp, UnaryOpEntry>,
    pub(crate) aggregates: HashMap<AggFunc, AggregateDescriptor>,
    pub(crate) sql_aggregate_names: HashMap<&'static str, AggFunc>,
    pub(crate) windows: HashMap<WindowFunc, WindowDescriptor>,
    pub(crate) sql_window_names: HashMap<&'static str, WindowFunc>,
}

static REGISTRY: OnceLock<FuncRegistry> = OnceLock::new();

fn lookup_ascii_upper<'a, V>(map: &'a HashMap<&'static str, V>, name: &str) -> Option<&'a V> {
    if name.bytes().all(|b| !b.is_ascii_lowercase()) {
        map.get(name)
    } else {
        let upper = name.to_ascii_uppercase();
        map.get(upper.as_str())
    }
}

impl FuncRegistry {
    /// Returns the process-wide immutable function registry.
    pub fn get() -> &'static FuncRegistry {
        REGISTRY.get_or_init(Self::build_default)
    }

    fn build_default() -> Self {
        let mut reg = Self {
            scalars: HashMap::new(),
            sql_scalar_names: HashMap::new(),
            binaries: HashMap::new(),
            unaries: HashMap::new(),
            aggregates: HashMap::new(),
            sql_aggregate_names: HashMap::new(),
            windows: HashMap::new(),
            sql_window_names: HashMap::new(),
        };
        reg.register_default_binaries();
        reg.register_default_unaries();
        reg.register_default_scalars();
        reg.register_default_aggregates();
        reg.register_default_windows();
        reg
    }

    pub fn scalar(&self, func: ScalarFunc) -> Option<&ScalarFuncEntry> {
        self.scalars.get(&func)
    }

    /// Looks up a SQL-callable scalar function by canonical name or alias (ASCII case-insensitive).
    pub fn lookup_sql_scalar(&self, name: &str) -> Option<&ScalarFuncEntry> {
        let &func = lookup_ascii_upper(&self.sql_scalar_names, name)?;
        self.scalars.get(&func)
    }

    /// Iterates all SQL-callable scalar entries in deterministic [`ScalarFunc::ALL`] order.
    pub fn sql_scalars(&self) -> impl Iterator<Item = &ScalarFuncEntry> {
        ScalarFunc::ALL
            .iter()
            .filter_map(|&func| self.scalars.get(&func))
            .filter(|entry| entry.sql_callable)
    }

    /// Iterates all SQL-callable scalar canonical names and aliases in deterministic order.
    pub fn sql_scalar_names(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.sql_scalars()
            .flat_map(|entry| std::iter::once(entry.sig.name).chain(entry.aliases.iter().copied()))
    }

    pub fn binary(&self, op: BinaryOp) -> Option<&BinaryOpEntry> {
        self.binaries.get(&op)
    }

    pub fn unary(&self, op: UnaryOp) -> Option<&UnaryOpEntry> {
        self.unaries.get(&op)
    }

    pub fn aggregate(&self, func: AggFunc) -> Option<&AggregateDescriptor> {
        self.aggregates.get(&func)
    }

    /// Looks up a SQL-callable aggregate by canonical name or alias (ASCII case-insensitive).
    pub fn lookup_sql_aggregate(&self, name: &str) -> Option<&AggregateDescriptor> {
        let &func = lookup_ascii_upper(&self.sql_aggregate_names, name)?;
        self.aggregates.get(&func)
    }

    pub fn aggregates(&self) -> impl Iterator<Item = &AggregateDescriptor> {
        self.aggregates.values()
    }

    /// Iterates all SQL-callable aggregate descriptors (excluding internal execution variants).
    pub fn sql_aggregates(&self) -> impl Iterator<Item = &AggregateDescriptor> {
        self.aggregates.values().filter(|desc| desc.sql_callable)
    }

    pub fn windows(&self) -> impl Iterator<Item = &WindowDescriptor> {
        self.windows.values()
    }

    pub fn window(&self, func: WindowFunc) -> Option<&WindowDescriptor> {
        self.windows.get(&func)
    }

    /// Looks up a SQL-callable window function by canonical name or alias (ASCII case-insensitive).
    pub fn lookup_sql_window(&self, name: &str) -> Option<&WindowDescriptor> {
        let &func = lookup_ascii_upper(&self.sql_window_names, name)?;
        self.windows.get(&func)
    }

    /// Iterates SQL-callable compatibility and syntax-macro functions lowered in the SQL binder.
    pub fn syntax_sql_functions(
        &self,
    ) -> impl Iterator<Item = &'static crate::pg_compat::CompatSqlScalar> {
        crate::pg_compat::COMPAT_SQL_SCALARS
            .iter()
            .chain(crate::pg_compat::SYNTAX_MACRO_SQL_FUNCTIONS.iter())
    }

    /// Iterates every SQL-callable scalar, aggregate, window, and syntax-macro canonical name
    /// and alias.
    pub fn sql_function_names(&self) -> impl Iterator<Item = &'static str> + '_ {
        let scalars = self.sql_scalar_names();
        let aggregates = self
            .sql_aggregates()
            .flat_map(|desc| std::iter::once(desc.name).chain(desc.aliases.iter().copied()));
        let windows = self
            .windows()
            .flat_map(|desc| std::iter::once(desc.name).chain(desc.aliases.iter().copied()));
        let syntax = self.syntax_sql_functions().map(|desc| desc.name);
        scalars.chain(aggregates).chain(windows).chain(syntax)
    }

    pub fn eval_binary(
        &self,
        op: BinaryOp,
        lhs: &Vector,
        rhs: &Vector,
        active: Option<&SelectivityVector>,
        out_type: &DataType,
    ) -> exn::Result<Vector, FunctionError> {
        let entry = self
            .binary(op)
            .ok_or_else(|| FunctionError::invalid_sql(format!("Unregistered binary op: {op}")))?;
        (entry.eval)(op, lhs, rhs, active, out_type)
    }

    pub fn eval_unary(
        &self,
        op: UnaryOp,
        arg: &Vector,
        active: Option<&SelectivityVector>,
        out_type: &DataType,
    ) -> exn::Result<Vector, FunctionError> {
        let entry = self
            .unary(op)
            .ok_or_else(|| FunctionError::invalid_sql(format!("Unregistered unary op: {op}")))?;
        (entry.eval)(op, arg, active, out_type)
    }

    pub fn eval_cast(
        &self,
        arg: &Vector,
        active: Option<&SelectivityVector>,
        target: &DataType,
    ) -> exn::Result<Vector, FunctionError> {
        kernels::eval_cast(arg, active, target)
    }

    pub fn eval_try_cast(
        &self,
        arg: &Vector,
        active: Option<&SelectivityVector>,
        target: &DataType,
    ) -> exn::Result<Vector, FunctionError> {
        kernels::eval_try_cast(arg, active, target)
    }

    pub fn eval_scalar(
        &self,
        func: ScalarFunc,
        args: &[&Vector],
        active: Option<&SelectivityVector>,
        out_type: &DataType,
        len: usize,
    ) -> exn::Result<Vector, FunctionError> {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        self.eval_scalar_for_host(&host, func, args, active, out_type, len)
    }

    pub fn eval_scalar_for_host(
        &self,
        host: &goose_ir::GlobalContext,
        func: ScalarFunc,
        args: &[&Vector],
        active: Option<&SelectivityVector>,
        out_type: &DataType,
        len: usize,
    ) -> exn::Result<Vector, FunctionError> {
        let entry = self.scalar(func).ok_or_else(|| {
            FunctionError::invalid_sql(format!("Unregistered scalar function: {func}"))
        })?;
        if !entry.sig.accepts_arity(args.len()) {
            exn::bail!(FunctionError::invalid_sql(format!(
                "Invalid argument count {} for {}",
                args.len(),
                entry.sig.name
            )));
        }
        if let [Vector::Dictionary(dict), rest @ ..] = args
            && let Some(result) = entry.eval_dictionary(dict, rest, active, out_type)?
        {
            return Ok(result);
        }
        let result = entry.eval_for_host(host, args, active, out_type, len)?;
        // Specialized scalar kernels may fold a batch to one broadcast value.
        // The registry exposes the same result validity as nonconstant inputs.
        if matches!(&result, Vector::Constant(c) if !c.value().is_null()) {
            return result
                .with_active_rows(active.and_then(SelectivityVector::bitmap))
                .map_err(FunctionError::from_vector);
        }
        Ok(result)
    }

    pub fn eval_range_binary(
        &self,
        op: BinaryOp,
        lhs: &DataRange,
        rhs: &DataRange,
        out_type: &DataType,
    ) -> Option<DataRange> {
        let entry = self.binary(op)?;
        (entry.eval_range)(op, lhs, rhs, out_type)
    }

    pub fn eval_range_unary(
        &self,
        op: UnaryOp,
        arg: &DataRange,
        out_type: &DataType,
    ) -> Option<DataRange> {
        let entry = self.unary(op)?;
        (entry.eval_range)(op, arg, out_type)
    }

    pub fn eval_range_cast(&self, arg: &DataRange, target: &DataType) -> Option<DataRange> {
        interval::eval_range_cast(arg, target)
    }

    pub fn eval_range_scalar(
        &self,
        func: ScalarFunc,
        args: &[&DataRange],
        out_type: &DataType,
    ) -> Option<DataRange> {
        let entry = self.scalar(func)?;
        (entry.eval_range)(args, out_type)
    }

    pub fn eval_scalar_cast(
        &self,
        arg: &ScalarValue,
        target: &DataType,
    ) -> exn::Result<ScalarValue, FunctionError> {
        let v = Vector::new_constant(arg.clone(), 1);
        let out = self.eval_cast(&v, None, target)?;
        Ok(out.get_scalar(0))
    }

    pub fn eval_scalar_try_cast(
        &self,
        arg: &ScalarValue,
        target: &DataType,
    ) -> exn::Result<ScalarValue, FunctionError> {
        let v = Vector::new_constant(arg.clone(), 1);
        let out = self.eval_try_cast(&v, None, target)?;
        Ok(out.get_scalar(0))
    }

    pub fn eval_scalar_func(
        &self,
        func: ScalarFunc,
        args: &[ScalarValue],
        out_type: &DataType,
    ) -> exn::Result<ScalarValue, FunctionError> {
        let vecs: Vec<Vector> = args
            .iter()
            .map(|sv| Vector::new_constant(sv.clone(), 1))
            .collect();
        let refs: Vec<&Vector> = vecs.iter().collect();
        let out = self.eval_scalar(func, &refs, None, out_type, 1)?;
        Ok(out.get_scalar(0))
    }

    /// Evaluates a pure constant [`Expr`] over a 1-row empty-schema context through `FuncRegistry`.
    ///
    /// Returns `None` if the expression references columns/subqueries/aggregates or raises a
    /// runtime error (e.g. `1 / 0` inside an unselected `CASE` arm must not fail at plan time).
    #[stacksafe]
    pub fn eval_constant_expr(&self, expr: &Expr) -> Option<ScalarValue> {
        let empty = Schema::empty();
        let vec = self.eval_const_vec_result(expr, &empty).ok()??;
        Some(vec.get_scalar(0))
    }

    #[stacksafe]
    fn eval_const_vec_result(
        &self,
        expr: &Expr,
        schema: &Schema,
    ) -> exn::Result<Option<Vector>, FunctionError> {
        const N: usize = 1;
        macro_rules! child {
            ($expr:expr) => {
                match self.eval_const_vec_result($expr, schema)? {
                    Some(vector) => vector,
                    None => return Ok(None),
                }
            };
        }

        let result = match expr {
            Expr::Literal(v) => Vector::new_constant(v.clone(), N),
            Expr::Try(expr) => {
                if expr.any_expr(&mut |node| {
                    matches!(
                        node,
                        Expr::Column { .. }
                            | Expr::OuterColumn { .. }
                            | Expr::ScalarSubquery(_)
                            | Expr::InSubquery { .. }
                            | Expr::Exists { .. }
                            | Expr::Aggregate { .. }
                    )
                }) {
                    return Ok(None);
                }
                let data_type = expr.data_type(schema).map_err(FunctionError::from_ir)?;
                return match self.eval_const_vec_result(expr, schema) {
                    Err(error) if error.code.is_try_recoverable() => {
                        Ok(Some(Vector::new_null(data_type, N)))
                    }
                    result => result,
                };
            }
            Expr::Cast { expr, data_type } => self.eval_cast(&child!(expr), None, data_type)?,
            Expr::TryCast { expr, data_type } => {
                self.eval_try_cast(&child!(expr), None, data_type)?
            }
            Expr::UnaryExpr {
                op,
                expr,
                data_type,
            } => self.eval_unary(*op, &child!(expr), None, data_type)?,
            Expr::BinaryExpr {
                left,
                op,
                right,
                data_type,
            } => {
                let left = child!(left);
                let short_circuit = op.is_logical()
                    && matches!(
                        (op, left.get_scalar(0)),
                        (BinaryOp::And, ScalarValue::Boolean(false))
                            | (BinaryOp::Or, ScalarValue::Boolean(true))
                    );
                if short_circuit {
                    return Ok(Some(left));
                }
                self.eval_binary(*op, &left, &child!(right), None, data_type)?
            }
            Expr::IsNull(inner) => kernels::eval_is_null(&child!(inner), false),
            Expr::IsNotNull(inner) => kernels::eval_is_null(&child!(inner), true),
            Expr::InList {
                expr,
                list,
                negated,
            } if !list.is_empty() => {
                let lhs = child!(expr);
                if lhs.get_scalar(0).is_null() {
                    Vector::new_null(DataType::Boolean, N)
                } else {
                    let mut found = false;
                    let mut saw_null = false;
                    for item in list {
                        let rhs = child!(item);
                        let eq =
                            self.eval_binary(BinaryOp::Eq, &lhs, &rhs, None, &DataType::Boolean)?;
                        match eq.get_scalar(0) {
                            ScalarValue::Boolean(true) => {
                                found = true;
                                break;
                            }
                            ScalarValue::Null(_) => saw_null = true,
                            _ => {}
                        }
                    }
                    let out = if found {
                        ScalarValue::Boolean(!*negated)
                    } else if saw_null {
                        ScalarValue::Null(DataType::Boolean)
                    } else {
                        ScalarValue::Boolean(*negated)
                    };
                    Vector::new_constant(out, N)
                }
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                data_type,
            } => {
                let operand = match operand {
                    Some(operand) => Some(child!(operand)),
                    None => None,
                };
                // Only the arm that wins is evaluated, so an error in another arm stays unseen.
                let mut winner = else_expr.as_deref();
                for (when, then) in when_then {
                    let when = child!(when);
                    let matched = match &operand {
                        Some(operand) => self.eval_binary(
                            BinaryOp::Eq,
                            operand,
                            &when,
                            None,
                            &DataType::Boolean,
                        )?,
                        None => when,
                    };
                    if matched.get_scalar(0) == ScalarValue::Boolean(true) {
                        winner = Some(then);
                        break;
                    }
                }
                let Some(winner) = winner else {
                    return Ok(Some(Vector::new_null(data_type.clone(), N)));
                };
                let value = child!(winner);
                if *data_type == DataType::Null || value.data_type() == *data_type {
                    value
                } else {
                    self.eval_cast(&value, None, data_type)?
                }
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let value = child!(expr);
                let (low, high) = (child!(low), child!(high));
                let bool_type = &DataType::Boolean;
                let above = self.eval_binary(BinaryOp::GtEq, &value, &low, None, bool_type)?;
                let below = self.eval_binary(BinaryOp::LtEq, &value, &high, None, bool_type)?;
                let within = self.eval_binary(BinaryOp::And, &above, &below, None, bool_type)?;
                if *negated {
                    self.eval_unary(UnaryOp::Not, &within, None, bool_type)?
                } else {
                    within
                }
            }
            Expr::ScalarFunction {
                func: ScalarFunc::Coalesce,
                args,
                data_type,
            } => {
                for arg in args {
                    let value = child!(arg);
                    if !value.get_scalar(0).is_null() {
                        let result =
                            if *data_type == DataType::Null || value.data_type() == *data_type {
                                value
                            } else {
                                self.eval_cast(&value, None, data_type)?
                            };
                        return Ok(Some(result));
                    }
                }
                Vector::new_null(data_type.clone(), N)
            }
            Expr::ScalarFunction {
                func,
                args,
                data_type,
            } => {
                if !func.is_deterministic() {
                    return Ok(None);
                }
                let mut vectors = Vec::with_capacity(args.len());
                for arg in args {
                    vectors.push(child!(arg));
                }
                let refs: Vec<&Vector> = vectors.iter().collect();
                let out_dt = if *data_type != DataType::Null {
                    data_type.clone()
                } else {
                    expr.data_type(schema).map_err(FunctionError::from_ir)?
                };
                self.eval_scalar(*func, &refs, None, &out_dt, N)?
            }
            _ => return Ok(None),
        };
        Ok(Some(result))
    }
}
