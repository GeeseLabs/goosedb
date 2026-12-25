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

//! Formal algebraic expression properties.
//!
//! Replaces ad-hoc recursive boolean checks (`is_deterministic`, `expr_is_infallible`,
//! `contains_subquery`, `is_reorder_safe`, ...) with a single orthogonal property lattice:
//! - [`Volatility`]: totally ordered join-semilattice (`Immutable < Stable < Volatile`)
//! - [`Fallibility`]: totally ordered join-semilattice (`Infallible < Fallible`)
//! - [`ExprEffects`]: bitwise-OR join-semilattice of structural and scope effects
//!
//! Transformation-safety queries (`can_speculate`, `can_cse`, `can_reorder`,
//! `can_constant_fold`, `can_cache_result`) are one-line conjunctions of these orthogonal
//! axes so rules cannot accidentally omit volatility, totality, or scope checks.

use std::ops::BitOr;
use std::ops::BitOrAssign;

use crate::Expr;
use crate::ScalarFunc;
use crate::Schema;
use crate::properties::ColBound;

/// Evaluation stability of an expression with respect to repeated invocations.
///
/// Forms a totally ordered join-semilattice: `Immutable < Stable < Volatile`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum Volatility {
    /// Pure function of its argument values alone; identical inputs always yield identical
    /// outputs across rows, batches, and queries.
    #[default]
    Immutable,
    /// Constant within a single query snapshot, but may vary across distinct queries.
    /// Safe to CSE, reorder, or speculate within one query; must not be cached across queries.
    Stable,
    /// May return different outputs on repeated evaluation even for identical arguments
    /// within the same row or query (e.g. `RANDOM()`, `UUID()`, `UUID_V7()`, `SAMPLE_PRIORITY`).
    Volatile,
}

impl Volatility {
    /// Least upper bound in the `Immutable < Stable < Volatile` lattice.
    #[inline]
    pub const fn join(self, other: Self) -> Self {
        if (self as u8) >= (other as u8) {
            self
        } else {
            other
        }
    }
}

/// Runtime error totality of an expression over valid values of its input types.
///
/// Forms a totally ordered join-semilattice: `Infallible < Fallible`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum Fallibility {
    /// Guaranteed never to raise a runtime error on any value of its input types.
    #[default]
    Infallible,
    /// May raise a runtime error (e.g. division by zero, overflow, invalid cast/parse,
    /// subquery cardinality error).
    Fallible,
}

impl Fallibility {
    /// Least upper bound in the `Infallible < Fallible` lattice.
    #[inline]
    pub const fn join(self, other: Self) -> Self {
        if (self as u8) >= (other as u8) {
            self
        } else {
            other
        }
    }
}

/// Bitset of structural and lexical-scope effects present anywhere inside an expression.
///
/// Forms a join-semilattice under bitwise OR (`|`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExprEffects(u8);

impl ExprEffects {
    pub const EMPTY: Self = Self(0);
    /// References at least one local input column (`Expr::Column`).
    pub const COLUMN: Self = Self(1 << 0);
    /// References an enclosing query column (`Expr::OuterColumn`).
    pub const OUTER_REF: Self = Self(1 << 1);
    /// Contains an aggregate call (`Expr::Aggregate`).
    pub const AGGREGATE: Self = Self(1 << 2);
    /// Contains a nested subquery (`ScalarSubquery`, `Exists`, `InSubquery`).
    pub const SUBQUERY: Self = Self(1 << 3);
    /// Contains a set-returning / row-multiplying call (`ScalarFunc::Unnest`).
    pub const SET_RETURNING: Self = Self(1 << 4);
    /// Contains internal sampling priority (`ScalarFunc::SamplePriority`).
    pub const SAMPLE_PRIORITY: Self = Self(1 << 5);
    /// Contains an explicit error-suppressing `Expr::Try` wrapper.
    pub const TRY: Self = Self(1 << 6);

    /// Effects that disqualify an expression from being a plain local scalar.
    pub const NON_SCALAR: Self =
        Self(Self::OUTER_REF.0 | Self::AGGREGATE.0 | Self::SUBQUERY.0 | Self::SET_RETURNING.0);

    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    #[inline]
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    #[inline]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[inline]
    pub const fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }
}

impl BitOr for ExprEffects {
    type Output = Self;

    #[inline]
    fn bitor(self, rhs: Self) -> Self::Output {
        self.union(rhs)
    }
}

impl BitOrAssign for ExprEffects {
    #[inline]
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

/// Complete orthogonal algebraic summary of an [`Expr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExprProperties {
    pub volatility: Volatility,
    pub fallibility: Fallibility,
    pub effects: ExprEffects,
}

impl ExprProperties {
    /// Bottom element of the product lattice: immutable, infallible, zero effects.
    pub const PURE: Self = Self {
        volatility: Volatility::Immutable,
        fallibility: Fallibility::Infallible,
        effects: ExprEffects::EMPTY,
    };

    /// Least upper bound in the product lattice `(Volatility, Fallibility, ExprEffects)`.
    #[inline]
    pub const fn join(self, other: Self) -> Self {
        Self {
            volatility: self.volatility.join(other.volatility),
            fallibility: self.fallibility.join(other.fallibility),
            effects: self.effects.union(other.effects),
        }
    }

    /// True when the expression contains no volatile or set-returning calls.
    #[inline]
    pub const fn is_deterministic(self) -> bool {
        !matches!(self.volatility, Volatility::Volatile)
            && !self.effects.contains(ExprEffects::SET_RETURNING)
    }

    /// True when the expression is a deterministic local scalar function of its input columns
    /// (no volatility, outer refs, aggregates, subqueries, or set-returning calls).
    #[inline]
    pub const fn is_deterministic_scalar(self) -> bool {
        !matches!(self.volatility, Volatility::Volatile)
            && !self.effects.intersects(ExprEffects::NON_SCALAR)
    }

    /// True when the expression is guaranteed not to error on valid values of its input types.
    #[inline]
    pub const fn is_infallible(self) -> bool {
        matches!(self.fallibility, Fallibility::Infallible)
    }

    /// True when the expression can safely be speculated onto additional rows (e.g. pushed
    /// below a join, evaluated ahead of a short-circuit filter, or hoisted across cardinality
    /// changes) without introducing errors, changing volatile draws, or altering
    /// scope/multiplicity.
    #[inline]
    pub const fn can_speculate(self) -> bool {
        self.is_deterministic_scalar() && self.is_infallible()
    }

    /// True when identical expressions within one query can safely be deduplicated via CSE
    /// (`ExprKey`). Deterministic aggregates and outer references may share keys when their
    /// scope matches; volatile functions and set-returning calls never share keys.
    #[inline]
    pub const fn can_cse(self) -> bool {
        self.is_deterministic()
    }

    /// True when the expression can safely be reordered or deduplicated inside associative /
    /// commutative chains without altering short-circuit errors, volatility, or subquery semantics.
    #[inline]
    pub const fn can_reorder(self) -> bool {
        self.can_speculate()
    }

    /// True when the expression depends on no columns, scope, or volatile/stable state and can
    /// be folded to a constant (caller still handles any fallibility during evaluation).
    #[inline]
    pub const fn can_constant_fold(self) -> bool {
        matches!(self.volatility, Volatility::Immutable)
            && !self
                .effects
                .intersects(ExprEffects::COLUMN.union(ExprEffects::NON_SCALAR))
    }

    /// True when the expression's own volatility permits cross-query result caching.
    /// Correlated outer references (`OUTER_REF`) are deterministic relative to their enclosing
    /// query, so callers with `effects.contains(ExprEffects::SUBQUERY)` need only verify nested
    /// plans recursively.
    #[inline]
    pub const fn can_cache_result(self) -> bool {
        matches!(self.volatility, Volatility::Immutable)
    }
}

impl Expr {
    /// Derives intrinsic (schema-free) volatility and structural/scope effects in a single pass.
    ///
    /// Fallibility is set conservatively to [`Fallibility::Fallible`] because proving totality
    /// requires type/registry context; use [`Expr::properties_with`] (or
    /// `goose_function::expr_properties`) when totality is needed.
    pub fn intrinsic_properties(&self) -> ExprProperties {
        let mut volatility = Volatility::Immutable;
        let mut effects = ExprEffects::EMPTY;
        let _ = self.any_expr(&mut |node| {
            match node {
                Self::Column { .. } => {
                    effects |= ExprEffects::COLUMN;
                }
                Self::OuterColumn { .. } => {
                    effects |= ExprEffects::OUTER_REF;
                }
                Self::Aggregate { .. } => {
                    effects |= ExprEffects::AGGREGATE;
                }
                Self::ScalarSubquery(_) | Self::Exists { .. } | Self::InSubquery { .. } => {
                    effects |= ExprEffects::SUBQUERY;
                }
                Self::Try(_) => {
                    effects |= ExprEffects::TRY;
                }
                Self::ScalarFunction { func, .. } => {
                    volatility = volatility.join(func.volatility());
                    effects |= func.effects();
                }
                _ => {}
            }
            false
        });
        ExprProperties {
            volatility,
            fallibility: Fallibility::Fallible,
            effects,
        }
    }

    /// Derives the complete [`ExprProperties`] including schema- and registry-aware totality.
    pub fn properties_with(
        &self,
        schema: Option<&Schema>,
        outer_in_scope: bool,
        scalar_is_total: &impl Fn(ScalarFunc) -> bool,
        bounds: Option<(bool, Option<ColBound<'_>>)>,
    ) -> ExprProperties {
        let mut props = self.intrinsic_properties();
        props.fallibility =
            if self.is_infallible_with(schema, outer_in_scope, scalar_is_total, bounds) {
                Fallibility::Infallible
            } else {
                Fallibility::Fallible
            };
        props
    }
}
