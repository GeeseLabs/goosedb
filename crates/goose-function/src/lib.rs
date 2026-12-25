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
pub mod arith;
pub mod cast;
pub mod check;
pub mod cmp;
pub mod common_type;
pub mod crypto;
pub mod error;
mod interval;
pub mod kernels;
mod like;
pub mod overload;
pub mod range;
mod regex;
pub mod registry;
pub mod string;
pub mod temporal;
mod temporal_format;
pub mod variant;
mod variant_ops;
pub mod vectorize;

pub use aggr::AggregateDescriptor;
pub use aggr::WindowDescriptor;
pub use check::coerce_to;
pub use check::type_check;
pub use check::type_check_expr;
pub use check::type_check_window;
pub use error::FunctionError;
pub use kernels::MAX_STRING_BYTES;
pub use kernels::cast_vector;
pub use kernels::cast_vector_with_active;
pub use kernels::constant_matches_between;
pub use kernels::convert_string_case;
pub use kernels::eval_abs;
pub use kernels::eval_between_selection;
pub use kernels::eval_binary;
pub use kernels::eval_cmp_selection;
pub use kernels::eval_cmp_selection_with_active;
pub use kernels::eval_comparison;
pub use kernels::eval_extract_year;
pub use kernels::eval_is_null;
pub use kernels::eval_string_length;
pub use kernels::eval_string_upper_lower;
pub use kernels::eval_unary_neg;
pub use kernels::eval_unary_not;
pub use kernels::hash_key_column;
pub use kernels::hash_key_row;
pub use kernels::hash_vector;
pub use kernels::select_boolean;
pub use kernels::try_cast_vector;
pub use range::eval_expr_range;
pub use range::eval_expr_range_with;
pub use regex::CompiledRegexMatcher;
pub use regex::regex_matches_each;
pub use registry::BinaryOpEntry;
pub use registry::FuncRegistry;
pub use registry::FunctionSig;
pub use registry::ScalarFuncEntry;
pub use registry::UnaryOpEntry;
pub use registry::single_row_batch;
pub use string::CompiledLikeMatcher;
pub use vectorize::vectorize_1;
pub use vectorize::vectorize_1_fallible;
pub use vectorize::vectorize_1_nullable;
pub use vectorize::vectorize_1_nullable_fallible;
pub use vectorize::vectorize_2;
pub use vectorize::vectorize_2_fallible;
pub use vectorize::vectorize_2_nullable;
pub use vectorize::vectorize_2_nullable_fallible;
pub use vectorize::vectorize_3;
pub use vectorize::vectorize_3_fallible;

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
