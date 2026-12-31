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
    ExternalScalar {
        id: crate::FunctionId,
        args: Vec<UntypedExpr>,
    },
    BoundExternal {
        descriptor: Box<crate::ExternalScalarRef>,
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
        let mut stack = Vec::new();
        let push_children = |node: &mut Self, stack: &mut Vec<Self>| {
            let Ok(()) = node.try_for_each_child_mut(|child| {
                if !child.is_leaf() {
                    stack.push(child.take());
                }
                Ok::<_, std::convert::Infallible>(())
            });
        };
        push_children(self, &mut stack);
        while let Some(mut node) = stack.pop() {
            push_children(&mut node, &mut stack);
        }
    }
}

crate::expr::impl_ir_clone!(UntypedExpr, id; Located, JsonCast, BoundExternal);
crate::expr::impl_expr_walk!(UntypedExpr; Located, JsonCast, BoundExternal);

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

impl From<Expr> for UntypedExpr {
    #[stacksafe]
    fn from(mut expr: Expr) -> Self {
        match &mut expr {
            Expr::OuterColumn {
                id,
                qualifier,
                name,
                data_type,
                nullable,
                depth,
            } => UntypedExpr::OuterColumn {
                id: *id,
                qualifier: qualifier.take(),
                name: std::mem::take(name),
                data_type: std::mem::replace(data_type, DataType::Null),
                nullable: *nullable,
                depth: *depth,
            },
            Expr::ScalarSubquery(plan) => UntypedExpr::ScalarSubquery(Box::new(plan.take())),
            Expr::Exists { subquery, negated } => UntypedExpr::Exists {
                subquery: Box::new(subquery.take()),
                negated: *negated,
            },
            Expr::InSubquery {
                comparison,
                expr,
                subquery,
                negated,
            } => UntypedExpr::InSubquery {
                comparison: *comparison,
                expr: Box::new(UntypedExpr::from(expr.take())),
                subquery: Box::new(subquery.take()),
                negated: *negated,
            },
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => UntypedExpr::Column {
                id: *id,
                qualifier: qualifier.take(),
                name: std::mem::take(name),
            },
            Expr::Literal(v) => {
                UntypedExpr::Literal(std::mem::replace(v, ScalarValue::Null(DataType::Null)))
            }
            Expr::BinaryExpr {
                left, op, right, ..
            } => UntypedExpr::BinaryExpr {
                left: Box::new(UntypedExpr::from(left.take())),
                op: *op,
                right: Box::new(UntypedExpr::from(right.take())),
            },
            Expr::UnaryExpr { op, expr, .. } => UntypedExpr::UnaryExpr {
                op: *op,
                expr: Box::new(UntypedExpr::from(expr.take())),
            },
            Expr::Cast { expr, data_type } => UntypedExpr::Cast {
                expr: Box::new(UntypedExpr::from(expr.take())),
                data_type: std::mem::replace(data_type, DataType::Null),
            },
            Expr::TryCast { expr, data_type } => UntypedExpr::TryCast {
                expr: Box::new(UntypedExpr::from(expr.take())),
                data_type: std::mem::replace(data_type, DataType::Null),
            },
            Expr::Try(expr) => UntypedExpr::Try(Box::new(UntypedExpr::from(expr.take()))),
            Expr::Aggregate {
                func,
                args,
                order_by,
                distinct,
                ignore_nulls,
                limit,
                filter,
                ..
            } => UntypedExpr::Aggregate {
                func: *func,
                args: std::mem::take(args)
                    .into_iter()
                    .map(UntypedExpr::from)
                    .collect(),

                order_by: std::mem::take(order_by)
                    .into_iter()
                    .map(|s| UntypedSortExpr {
                        expr: UntypedExpr::from(s.expr),
                        asc: s.asc,
                        nulls_first: s.nulls_first,
                    })
                    .collect(),
                distinct: *distinct,
                ignore_nulls: *ignore_nulls,
                limit: *limit,
                filter: filter.take().map(|e| Box::new(UntypedExpr::from(*e))),
            },
            Expr::ExternalScalar { udf, args } => UntypedExpr::BoundExternal {
                descriptor: udf.clone(),
                args: std::mem::take(args).into_iter().map(Self::from).collect(),
            },
            Expr::ScalarFunction { func, args, .. } => UntypedExpr::ScalarFunction {
                func: *func,
                args: std::mem::take(args)
                    .into_iter()
                    .map(UntypedExpr::from)
                    .collect(),
            },
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => UntypedExpr::Case {
                operand: operand
                    .take()
                    .map(|mut e| Box::new(UntypedExpr::from(e.take()))),
                when_then: std::mem::take(when_then)
                    .into_iter()
                    .map(|(w, t)| (UntypedExpr::from(w), UntypedExpr::from(t)))
                    .collect(),
                else_expr: else_expr
                    .take()
                    .map(|mut e| Box::new(UntypedExpr::from(e.take()))),
            },
            Expr::IsNull(e) => UntypedExpr::IsNull(Box::new(UntypedExpr::from(e.take()))),
            Expr::IsNotNull(e) => UntypedExpr::IsNotNull(Box::new(UntypedExpr::from(e.take()))),
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => UntypedExpr::Between {
                expr: Box::new(UntypedExpr::from(expr.take())),
                negated: *negated,
                low: Box::new(UntypedExpr::from(low.take())),
                high: Box::new(UntypedExpr::from(high.take())),
            },
            Expr::InList {
                expr,
                list,
                negated,
            } => UntypedExpr::InList {
                expr: Box::new(UntypedExpr::from(expr.take())),
                list: std::mem::take(list)
                    .into_iter()
                    .map(UntypedExpr::from)
                    .collect(),
                negated: *negated,
            },
        }
    }
}
