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

//! Unified function registry, active-lane-aware vectorization combinators, co-located
//! `eval_range` zone-map interval propagation, and two-phase `UntypedExpr -> type_check -> Expr`.

pub mod aggr;
pub mod check;
pub mod common_type;
mod crypto;
mod error;
pub mod kernels;
mod math;
mod membership;
mod overload;
pub mod pg_compat;
pub mod predicate;
mod range;
pub mod registry;
pub mod stats;
pub mod string;
pub mod temporal;
pub mod variant;
mod vectorize;

pub use check::coerce_to;
pub use check::type_check;
pub use check::type_check_expr;
pub use check::type_check_window;
pub use error::FunctionError;
pub use kernels::MAX_STRING_BYTES;
pub use kernels::cast_vector;
pub use kernels::constant_matches_between;
pub use kernels::eval_between_selection;
pub use kernels::eval_cast;
pub use kernels::eval_cmp_selection_with_active;
pub use kernels::eval_comparison;
pub use kernels::eval_distinct;
pub use kernels::eval_distinct_selection;
pub use kernels::eval_is_null;
pub use kernels::eval_try_cast;
pub use kernels::hash_key_column;
pub use kernels::hash_key_row;
pub use kernels::hash_vector;
pub use kernels::select_boolean;
pub use pg_compat::COMPAT_SQL_SCALARS;
pub use pg_compat::CompatSqlScalar;
pub use pg_compat::PG_COMPAT_SERVER_VERSION;
pub use pg_compat::PG_COMPAT_SERVER_VERSION_NUM;
pub use pg_compat::builtin_pg_settings;
pub use pg_compat::merged_current_settings;
pub use pg_compat::resolve_current_setting;
pub use range::eval_expr_range;
pub use range::eval_expr_range_with;
pub use registry::BinaryOpEntry;
pub use registry::DictPolicy;
pub use registry::FuncRegistry;
pub use registry::ScalarFuncEntry;
pub use registry::UnaryOpEntry;
pub use string::CompiledLikeMatcher;
pub use string::CompiledRegexMatcher;
pub use string::regex_matches_each;

/// Internal hooks exposed strictly for integration tests under the `test-utils` feature.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_utils {
    pub use crate::kernels::convert_string_case;
    pub use crate::kernels::eval_abs;
    pub use crate::kernels::eval_binary;
    pub use crate::kernels::eval_bit_not;
    pub use crate::kernels::eval_cmp_selection;
    pub use crate::kernels::eval_comparison_with_active;
    pub use crate::kernels::eval_string_length;
    pub use crate::kernels::eval_string_upper_lower;
    pub use crate::kernels::eval_unary_neg;
    pub use crate::kernels::try_adjusted_decimal_product;
    pub use crate::kernels::try_cast_vector;
    pub use crate::overload::resolve as resolve_overload;
    pub use crate::vectorize::vectorize_1;
    pub use crate::vectorize::vectorize_1_fallible;
    pub use crate::vectorize::vectorize_1_nullable;
    pub use crate::vectorize::vectorize_1_nullable_fallible;
    pub use crate::vectorize::vectorize_2;
    pub use crate::vectorize::vectorize_2_fallible;
    pub use crate::vectorize::vectorize_2_nullable;
    pub use crate::vectorize::vectorize_2_nullable_fallible;
    pub use crate::vectorize::vectorize_3_fallible;

    pub fn operator_names() -> impl Iterator<Item = String> {
        let reg = crate::FuncRegistry::get();
        reg.binaries
            .keys()
            .map(|op| format!("{op:?}"))
            .chain(reg.unaries.keys().map(|op| format!("{op:?}")))
    }

    pub fn cast_vector_with_active(
        vec: &goose_vector::Vector,
        active: Option<&goose_vector::Bitmap>,
        target: &goose_ir::DataType,
        try_mode: bool,
    ) -> exn::Result<goose_vector::Vector, goose_vector::VectorError> {
        crate::kernels::cast_vector_with_active(vec, active, target, try_mode)
    }

    pub fn validate_try_operand(
        expr: &goose_ir::UntypedExpr,
    ) -> exn::Result<(), crate::FunctionError> {
        crate::check::validate_try_operand(expr)
    }

    pub fn eval_unary_not(
        vec: &goose_vector::Vector,
    ) -> exn::Result<goose_vector::Vector, goose_vector::VectorError> {
        crate::kernels::eval_unary_not(vec)
    }

    pub fn eval_extract_year(
        vec: &goose_vector::Vector,
    ) -> exn::Result<goose_vector::Vector, crate::FunctionError> {
        crate::temporal::eval_extract_year_dense(vec)
    }

    pub fn eval_octet_length(
        vec: &goose_vector::Vector,
        active: Option<&goose_vector::Bitmap>,
    ) -> exn::Result<goose_vector::Vector, goose_vector::VectorError> {
        crate::kernels::eval_octet_length(vec, active)
    }

    pub fn eval_string_length_with_active(
        vec: &goose_vector::Vector,
        active: Option<&goose_vector::Bitmap>,
    ) -> exn::Result<goose_vector::Vector, goose_vector::VectorError> {
        crate::kernels::eval_string_length_with_active(vec, active)
    }

    pub fn eval_string_upper_lower_with_active(
        vec: &goose_vector::Vector,
        upper: bool,
        active: Option<&goose_vector::Bitmap>,
    ) -> exn::Result<goose_vector::Vector, goose_vector::VectorError> {
        crate::kernels::eval_string_upper_lower_with_active(vec, upper, active)
    }
}

/// Whether a registered scalar function never errors on valid typed inputs.
pub fn scalar_is_total(func: goose_ir::ScalarFunc) -> bool {
    FuncRegistry::get()
        .scalar(func)
        .is_some_and(|entry| !entry.sig.fallible)
}

/// Derives the complete algebraic [`goose_ir::ExprProperties`] (volatility, totality, and
/// structural/scope effects) for a bound expression against an optional input schema.
pub fn expr_properties(
    expr: &goose_ir::Expr,
    schema: Option<&goose_ir::Schema>,
) -> goose_ir::ExprProperties {
    expr.properties_with(schema, false, &scalar_is_total, None)
}

/// Whether a bound expression can be evaluated outside its current selection without raising a
/// runtime error. Callers that also require deterministic local scalar semantics (e.g. join
/// pushdown, disjunction hoisting, or expression reordering) should check
/// [`expr_properties`]`(expr, schema).can_speculate()` instead.
pub fn expr_is_infallible(expr: &goose_ir::Expr, schema: Option<&goose_ir::Schema>) -> bool {
    expr.is_infallible_with(schema, false, &scalar_is_total, None)
}
