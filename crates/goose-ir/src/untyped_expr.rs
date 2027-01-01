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

//! Untyped expression IR produced by SQL / DataFrame frontends before `type_check`.

use stacksafe::stacksafe;

use crate::expr::AggFunc;
use crate::expr::BinaryOp;
use crate::expr::Expr;
use crate::expr::ScalarFunc;
use crate::expr::UnaryOp;
use crate::plan::LogicalPlan;
use crate::plan::SortExpr;
use crate::types::ColumnId;
use crate::types::DataType;
use crate::types::ScalarValue;
use crate::window::WindowExpr;
use crate::window::WindowFrame;
use crate::window::WindowFunc;

#[derive(Debug, Clone)]
pub struct UntypedSortExpr {
    pub expr: UntypedExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone)]
pub struct UntypedWindowExpr {
    pub func: WindowFunc,
    pub args: Vec<UntypedExpr>,
    pub partition_by: Vec<UntypedExpr>,
    pub order_by: Vec<UntypedSortExpr>,
    pub frame: Option<WindowFrame>,
    pub filter: Option<Box<UntypedExpr>>,
    pub ignore_nulls: bool,
}

/// Phase-1 untyped expression AST lowered by `SqlBinder` and `DataFrame` builders,
/// then type-checked into a typed [`Expr`] with explicit [`Expr::Cast`] nodes and
/// O(1) infallible [`Expr::get_type`].
#[derive(Debug)]
pub enum UntypedExpr {
    Located {
        expr: Box<Self>,
        span: crate::SourceSpan,
    },
    /// Already type-checked [`Expr`] subtree preserved across SQL alias resolution so
    /// `type_check` returns it in O(1) without re-walking or re-typing the subtree.
    Typed(Expr),
    OuterColumn {
        id: ColumnId,
        qualifier: Option<String>,
        name: String,
        data_type: DataType,
        nullable: bool,
        depth: usize,
    },
    ScalarSubquery(Box<LogicalPlan>),
    Exists {
        subquery: Box<LogicalPlan>,
        negated: bool,
    },
    InSubquery {
        comparison: BinaryOp,
        expr: Box<UntypedExpr>,
        subquery: Box<LogicalPlan>,
        negated: bool,
    },
    Column {
        id: ColumnId,
        qualifier: Option<String>,
        name: String,
    },
    Literal(ScalarValue),
    BinaryExpr {
        left: Box<UntypedExpr>,
        op: BinaryOp,
        right: Box<UntypedExpr>,
    },
    UnaryExpr {
        op: UnaryOp,
        expr: Box<UntypedExpr>,
    },
    Cast {
        expr: Box<UntypedExpr>,
        data_type: DataType,
    },
    TryCast {
        expr: Box<UntypedExpr>,
        data_type: DataType,
    },
    /// `CAST(expr AS JSON/JSONB)` or `TRY_CAST(expr AS JSON/JSONB)`: parses JSON text when
    /// `expr` has type `Utf8`, and otherwise casts/boxes into `DataType::Variant`.
    JsonCast {
        expr: Box<UntypedExpr>,
        try_cast: bool,
    },
    Try(Box<UntypedExpr>),
    Aggregate {
        func: AggFunc,
        args: Vec<UntypedExpr>,
        order_by: Vec<UntypedSortExpr>,
        distinct: bool,
        ignore_nulls: bool,
        limit: Option<u64>,
        filter: Option<Box<UntypedExpr>>,
    },
    ScalarFunction {
        func: ScalarFunc,
        args: Vec<UntypedExpr>,
    },
    Case {
        operand: Option<Box<UntypedExpr>>,
        when_then: Vec<(UntypedExpr, UntypedExpr)>,
        else_expr: Option<Box<UntypedExpr>>,
    },
    IsNull(Box<UntypedExpr>),
    IsNotNull(Box<UntypedExpr>),
    Between {
        expr: Box<UntypedExpr>,
        negated: bool,
        low: Box<UntypedExpr>,
        high: Box<UntypedExpr>,
    },
    InList {
        expr: Box<UntypedExpr>,
        list: Vec<UntypedExpr>,
        negated: bool,
    },
}

impl Default for UntypedExpr {
    fn default() -> Self {
        Self::Literal(ScalarValue::Null(DataType::Null))
    }
}

impl UntypedExpr {
    /// Replaces `self` with a cheap null placeholder and returns the previous value.
    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}

impl Drop for UntypedExpr {
    fn drop(&mut self) {
        if self.is_leaf() {
            return;
        }
        let mut stack = crate::expr::DropWorklist::default();
        crate::expr::push_untyped_drop_children(self, &mut stack);
        stack.drain();
    }
}

crate::expr::for_each_shared_expr_variant!(
    crate::expr::impl_ir_clone,
    UntypedExpr,
    skip_cached,
    extra_tuples: [Typed],
    extra_structs: [Located { expr, span }, JsonCast { expr, try_cast }]
);
crate::expr::impl_expr_walk!(UntypedExpr; Located, JsonCast, Typed);

impl From<SortExpr> for UntypedSortExpr {
    fn from(s: SortExpr) -> Self {
        Self {
            expr: UntypedExpr::from(s.expr),
            asc: s.asc,
            nulls_first: s.nulls_first,
        }
    }
}

impl From<WindowExpr> for UntypedWindowExpr {
    fn from(w: WindowExpr) -> Self {
        Self {
            func: w.func,
            args: w.args.into_iter().map(UntypedExpr::from).collect(),
            partition_by: w.partition_by.into_iter().map(UntypedExpr::from).collect(),
            order_by: w.order_by.into_iter().map(UntypedSortExpr::from).collect(),
            frame: w.frame,
            filter: w.filter.map(|f| Box::new(UntypedExpr::from(*f))),
            ignore_nulls: w.ignore_nulls,
        }
    }
}

trait MoveToUntyped<Out> {
    fn move_to_untyped(&mut self) -> Out;
}

macro_rules! impl_copy_move_to_untyped {
    ($($ty:ty),* $(,)?) => {
        $(
            impl MoveToUntyped<$ty> for $ty {
                #[inline]
                fn move_to_untyped(&mut self) -> $ty {
                    *self
                }
            }
        )*
    };
}

impl_copy_move_to_untyped!(
    ColumnId,
    bool,
    usize,
    BinaryOp,
    UnaryOp,
    AggFunc,
    ScalarFunc,
    Option<u64>,
);

impl MoveToUntyped<String> for String {
    #[inline]
    fn move_to_untyped(&mut self) -> String {
        std::mem::take(self)
    }
}

impl MoveToUntyped<Option<String>> for Option<String> {
    #[inline]
    fn move_to_untyped(&mut self) -> Option<String> {
        self.take()
    }
}

impl MoveToUntyped<DataType> for DataType {
    #[inline]
    fn move_to_untyped(&mut self) -> DataType {
        std::mem::replace(self, DataType::Null)
    }
}

impl MoveToUntyped<ScalarValue> for ScalarValue {
    #[inline]
    fn move_to_untyped(&mut self) -> ScalarValue {
        std::mem::replace(self, ScalarValue::Null(DataType::Null))
    }
}

impl MoveToUntyped<Box<LogicalPlan>> for Box<LogicalPlan> {
    #[inline]
    fn move_to_untyped(&mut self) -> Box<LogicalPlan> {
        Box::new(self.take())
    }
}

impl MoveToUntyped<Box<UntypedExpr>> for Box<Expr> {
    #[inline]
    fn move_to_untyped(&mut self) -> Box<UntypedExpr> {
        Box::new(UntypedExpr::from(self.take()))
    }
}

impl MoveToUntyped<Option<Box<UntypedExpr>>> for Option<Box<Expr>> {
    #[inline]
    fn move_to_untyped(&mut self) -> Option<Box<UntypedExpr>> {
        self.take()
            .map(|mut e| Box::new(UntypedExpr::from(e.take())))
    }
}

impl MoveToUntyped<Vec<UntypedExpr>> for Vec<Expr> {
    #[inline]
    fn move_to_untyped(&mut self) -> Vec<UntypedExpr> {
        std::mem::take(self)
            .into_iter()
            .map(UntypedExpr::from)
            .collect()
    }
}

impl MoveToUntyped<Vec<UntypedSortExpr>> for Vec<SortExpr> {
    #[inline]
    fn move_to_untyped(&mut self) -> Vec<UntypedSortExpr> {
        std::mem::take(self)
            .into_iter()
            .map(UntypedSortExpr::from)
            .collect()
    }
}

impl MoveToUntyped<Vec<(UntypedExpr, UntypedExpr)>> for Vec<(Expr, Expr)> {
    #[inline]
    fn move_to_untyped(&mut self) -> Vec<(UntypedExpr, UntypedExpr)> {
        std::mem::take(self)
            .into_iter()
            .map(|(w, t)| (UntypedExpr::from(w), UntypedExpr::from(t)))
            .collect()
    }
}

macro_rules! impl_from_expr_for_untyped {
    (
        tuples: [$($tuple:ident),* $(,)?];
        structs: [$($variant:ident { $($field:ident),+ } $(cached [$($cached:ident),+])?),* $(,)?]
    ) => {
        impl From<Expr> for UntypedExpr {
            #[stacksafe]
            fn from(mut expr: Expr) -> Self {
                match &mut expr {
                    $(Expr::$tuple(v) => UntypedExpr::$tuple(v.move_to_untyped()),)*
                    $(Expr::$variant { $($field,)+ $($($cached: _,)+)? } => UntypedExpr::$variant {
                        $($field: $field.move_to_untyped(),)+
                    },)*
                }
            }
        }
    };
}

crate::expr::for_each_shared_expr_variant!(impl_from_expr_for_untyped);
