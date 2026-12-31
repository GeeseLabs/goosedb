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

//! Physical bit-exact hashing and equality for structural plan interning.

use std::hash::Hash;
use std::hash::Hasher;

use stacksafe::stacksafe;

use crate::AggFunc;
use crate::AsofJoinSpec;
use crate::AsofJoinType;
use crate::AsofMatchOp;
use crate::BinaryOp;
use crate::ColumnId;
use crate::CteDef;
use crate::DataType;
use crate::Expr;
use crate::Field;
use crate::FrameBound;
use crate::GroupingSet;
use crate::JoinKind;
use crate::JoinType;
use crate::LogicalPlan;
use crate::MarkInSpec;
use crate::RangeOffset;
use crate::ScalarFunc;
use crate::ScalarValue;
use crate::ScanKeySet;
use crate::Schema;
use crate::SortExpr;
use crate::TableScanSpec;
use crate::UnaryOp;
use crate::UnnestMode;
use crate::WindowExpr;
use crate::WindowFrame;
use crate::WindowFunc;
use crate::expr::for_each_expr_identity_variant;
use crate::expr::literal_identity_hash;
use crate::plan::for_each_plan_shallow_variant;

pub(crate) trait PhysicalIdentity {
    fn physical_eq(&self, other: &Self) -> bool;
    fn physical_hash<H: Hasher>(&self, state: &mut H);
}

macro_rules! impl_std_physical_identity {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl PhysicalIdentity for $ty {
                #[inline]
                fn physical_eq(&self, other: &Self) -> bool {
                    self == other
                }

                #[inline]
                fn physical_hash<H: Hasher>(&self, state: &mut H) {
                    self.hash(state);
                }
            }
        )+
    };
}

impl_std_physical_identity!(
    bool,
    u64,
    i64,
    i8,
    i128,
    usize,
    String,
    ColumnId,
    DataType,
    BinaryOp,
    UnaryOp,
    AggFunc,
    ScalarFunc,
    crate::ExternalScalarRef,
    WindowFunc,
    JoinType,
    AsofJoinType,
    AsofMatchOp,
    UnnestMode,
    GroupingSet,
    ScanKeySet,
);

impl<T: PhysicalIdentity + ?Sized> PhysicalIdentity for &T {
    #[inline]
    fn physical_eq(&self, other: &Self) -> bool {
        (**self).physical_eq(&**other)
    }

    #[inline]
    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        (**self).physical_hash(state);
    }
}

impl<T: PhysicalIdentity + ?Sized> PhysicalIdentity for Box<T> {
    #[inline]
    fn physical_eq(&self, other: &Self) -> bool {
        (**self).physical_eq(&**other)
    }

    #[inline]
    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        (**self).physical_hash(state);
    }
}

impl<T: PhysicalIdentity> PhysicalIdentity for [T] {
    #[inline]
    fn physical_eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().zip(other).all(|(a, b)| a.physical_eq(b))
    }

    #[inline]
    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        self.len().hash(state);
        for item in self {
            item.physical_hash(state);
        }
    }
}

impl<T: PhysicalIdentity> PhysicalIdentity for Vec<T> {
    #[inline]
    fn physical_eq(&self, other: &Self) -> bool {
        self.as_slice().physical_eq(other.as_slice())
    }

    #[inline]
    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().physical_hash(state);
    }
}

impl<T: PhysicalIdentity> PhysicalIdentity for Option<T> {
    #[inline]
    fn physical_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Some(a), Some(b)) => a.physical_eq(b),
            (None, None) => true,
            _ => false,
        }
    }

    #[inline]
    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Some(v) => {
                1u8.hash(state);
                v.physical_hash(state);
            }
            None => 0u8.hash(state),
        }
    }
}

macro_rules! impl_tuple_physical_identity {
    ($(($($idx:tt : $T:ident),+)),+ $(,)?) => {
        $(
            impl<$($T: PhysicalIdentity),+> PhysicalIdentity for ($($T,)+) {
                #[inline]
                fn physical_eq(&self, other: &Self) -> bool {
                    $(self.$idx.physical_eq(&other.$idx))&&+
                }

                #[inline]
                fn physical_hash<H: Hasher>(&self, state: &mut H) {
                    $(self.$idx.physical_hash(state);)+
                }
            }
        )+
    };
}

impl_tuple_physical_identity!(
    (0: T0),
    (0: T0, 1: T1),
    (0: T0, 1: T1, 2: T2),
    (0: T0, 1: T1, 2: T2, 3: T3),
    (0: T0, 1: T1, 2: T2, 3: T3, 4: T4),
    (0: T0, 1: T1, 2: T2, 3: T3, 4: T4, 5: T5),
    (0: T0, 1: T1, 2: T2, 3: T3, 4: T4, 5: T5, 6: T6),
    (0: T0, 1: T1, 2: T2, 3: T3, 4: T4, 5: T5, 6: T6, 7: T7),
);

macro_rules! impl_struct_physical_identity {
    ($($ty:ty { $($field:ident),+ $(,)? }),+ $(,)?) => {
        $(
            impl PhysicalIdentity for $ty {
                #[inline]
                fn physical_eq(&self, other: &Self) -> bool {
                    $(self.$field.physical_eq(&other.$field))&&+
                }

                #[inline]
                fn physical_hash<H: Hasher>(&self, state: &mut H) {
                    $(self.$field.physical_hash(state);)+
                }
            }
        )+
    };
}

impl PhysicalIdentity for ScalarValue {
    #[inline]
    fn physical_eq(&self, other: &Self) -> bool {
        self.structural_eq(other)
    }

    #[inline]
    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        literal_identity_hash(self, state);
    }
}

impl PhysicalIdentity for Field {
    #[inline]
    fn physical_eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.nullable == other.nullable
            && self.name == other.name
            && self.qualifier == other.qualifier
            && self.data_type == other.data_type
    }

    #[inline]
    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        if self.id.is_bound() {
            let packed = (u64::from(self.id.0) << 32)
                | (u64::from(self.nullable) << 31)
                | ((self.name.len() as u64 & 0x7fff) << 16)
                | (self
                    .qualifier
                    .as_ref()
                    .map_or(0u64, |q| (q.len() as u64) + 1)
                    & 0xffff);
            state.write_u64(packed);
            std::mem::discriminant(&self.data_type).hash(state);
        } else {
            self.id.hash(state);
            self.qualifier.hash(state);
            self.name.hash(state);
            self.data_type.hash(state);
            self.nullable.hash(state);
        }
    }
}

impl PhysicalIdentity for RangeOffset {
    fn physical_eq(&self, other: &Self) -> bool {
        match (*self, *other) {
            (Self::Exact(n1, s1), Self::Exact(n2, s2)) => (n1, s1) == (n2, s2),
            (Self::Float(f1), Self::Float(f2)) => f1.0.to_bits() == f2.0.to_bits(),
            (
                Self::Interval {
                    months: m1,
                    micros: u1,
                },
                Self::Interval {
                    months: m2,
                    micros: u2,
                },
            ) => (m1, u1) == (m2, u2),
            _ => false,
        }
    }

    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match *self {
            Self::Exact(n, s) => {
                n.hash(state);
                s.hash(state);
            }
            Self::Float(f) => f.0.to_bits().hash(state),
            Self::Interval { months, micros } => {
                months.hash(state);
                micros.hash(state);
            }
        }
    }
}

impl<O: PhysicalIdentity> PhysicalIdentity for FrameBound<O> {
    fn physical_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::UnboundedPreceding, Self::UnboundedPreceding)
            | (Self::CurrentRow, Self::CurrentRow)
            | (Self::UnboundedFollowing, Self::UnboundedFollowing) => true,
            (Self::Preceding(x), Self::Preceding(y)) | (Self::Following(x), Self::Following(y)) => {
                x.physical_eq(y)
            }
            _ => false,
        }
    }

    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Preceding(o) | Self::Following(o) => o.physical_hash(state),
            Self::UnboundedPreceding | Self::CurrentRow | Self::UnboundedFollowing => {}
        }
    }
}

impl PhysicalIdentity for WindowFrame {
    fn physical_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Rows { start: sa, end: ea }, Self::Rows { start: sb, end: eb }) => {
                sa.physical_eq(sb) && ea.physical_eq(eb)
            }
            (Self::Range { start: sa, end: ea }, Self::Range { start: sb, end: eb }) => {
                sa.physical_eq(sb) && ea.physical_eq(eb)
            }
            _ => false,
        }
    }

    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Rows { start, end } => {
                start.physical_hash(state);
                end.physical_hash(state);
            }
            Self::Range { start, end } => {
                start.physical_hash(state);
                end.physical_hash(state);
            }
        }
    }
}

impl PhysicalIdentity for JoinKind {
    fn physical_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Regular(a), Self::Regular(b)) => a == b,
            (Self::Asof(a), Self::Asof(b)) => a.physical_eq(b),
            (Self::MarkIn(a), Self::MarkIn(b)) => a.physical_eq(b),
            _ => false,
        }
    }

    fn physical_hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Regular(jt) => jt.hash(state),
            Self::Asof(spec) => spec.physical_hash(state),
            Self::MarkIn(spec) => spec.physical_hash(state),
        }
    }
}

impl_struct_physical_identity!(
    Schema { fields },
    SortExpr {
        asc,
        nulls_first,
        expr,
    },
    WindowExpr {
        func,
        ignore_nulls,
        data_type,
        frame,
        args,
        partition_by,
        order_by,
        filter,
    },
    AsofJoinSpec {
        join_type,
        match_op,
        left_time,
        right_time,
    },
    MarkInSpec {
        left_expr,
        right_expr,
    },
    TableScanSpec {
        table_name,
        projection,
        limit,
        key_sets,
        schema,
        filters,
    },
    CteDef {
        id,
        materialized,
        plan,
    },
);

macro_rules! impl_expr_physical_identity {
    ($($tuple:ident),*; $($variant:ident { $($field:ident),+ } $(ignoring $cached:ident)?),*) => {
        impl PhysicalIdentity for Expr {
            #[stacksafe]
            fn physical_eq(&self, other: &Self) -> bool {
                match self {
                    Self::Column { id, qualifier, name, data_type } => {
                        let left = (id, qualifier, name, data_type);
                        matches!(
                            other,
                            Self::Column { id, qualifier, name, data_type }
                                if left == (id, qualifier, name, data_type)
                        )
                    }
                    Self::OuterColumn { id, qualifier, name, data_type, nullable, depth } => {
                        let left = (id, qualifier, name, data_type, nullable, depth);
                        matches!(
                            other,
                            Self::OuterColumn { id, qualifier, name, data_type, nullable, depth }
                                if left == (id, qualifier, name, data_type, nullable, depth)
                        )
                    }
                    Self::Literal(left) => {
                        matches!(other, Self::Literal(right) if left.structural_eq(right))
                    }
                    $(Self::$tuple(left) => {
                        matches!(other, Self::$tuple(right) if left.physical_eq(right))
                    },)*
                    $(Self::$variant { $($field),+ $(, $cached)? } => {
                        let left = ($($field,)+ $($cached,)?);
                        matches!(
                            other,
                            Self::$variant { $($field),+ $(, $cached)? }
                                if left.physical_eq(&($($field,)+ $($cached,)?))
                        )
                    },)*
                }
            }

            #[stacksafe]
            fn physical_hash<H: Hasher>(&self, state: &mut H) {
                std::mem::discriminant(self).hash(state);
                match self {
                    Self::Column { id, qualifier, name, data_type } => {
                        if id.is_bound() {
                            let packed = (u64::from(id.0) << 32)
                                | ((name.len() as u64 & 0xffff) << 16)
                                | (qualifier.as_ref().map_or(0u64, |q| (q.len() as u64) + 1) & 0xffff);
                            state.write_u64(packed);
                            std::mem::discriminant(data_type).hash(state);
                        } else {
                            id.hash(state);
                            qualifier.hash(state);
                            name.hash(state);
                            data_type.hash(state);
                        }
                    }
                    Self::OuterColumn { id, qualifier, name, data_type, nullable, depth } => {
                        id.hash(state);
                        qualifier.hash(state);
                        name.hash(state);
                        data_type.hash(state);
                        nullable.hash(state);
                        depth.hash(state);
                    }
                    Self::Literal(v) => literal_identity_hash(v, state),
                    $(Self::$tuple(inner) => inner.physical_hash(state),)*
                    $(Self::$variant { $($field),+ $(, $cached)? } => {
                        $($field.physical_hash(state);)+
                        $($cached.physical_hash(state);)?
                    },)*
                }
            }
        }
    };
}

for_each_expr_identity_variant!(impl_expr_physical_identity);

macro_rules! impl_plan_physical_identity {
    ($($variant:ident { shallow: [$($shallow:ident),+], children: [$($child:ident),*] }),*) => {
        impl PhysicalIdentity for LogicalPlan {
            #[stacksafe]
            fn physical_eq(&self, other: &Self) -> bool {
                match self {
                    Self::TableScan(a) => matches!(other, Self::TableScan(b) if a.physical_eq(b)),
                    Self::WithCtes { ctes, body } => {
                        let left = (ctes, body);
                        matches!(other, Self::WithCtes { ctes, body } if left.physical_eq(&(ctes, body)))
                    }
                    $(Self::$variant { $($shallow,)+ $($child,)* } => {
                        let left = ($($shallow,)+ $($child,)*);
                        matches!(
                            other,
                            Self::$variant { $($shallow,)+ $($child,)* }
                                if left.physical_eq(&($($shallow,)+ $($child,)*))
                        )
                    },)*
                }
            }

            #[stacksafe]
            fn physical_hash<H: Hasher>(&self, state: &mut H) {
                hash_shallow_op(self, state);
                let Ok(()) = self.try_for_each_child(|child| {
                    child.physical_hash(state);
                    Ok::<_, std::convert::Infallible>(())
                });
            }
        }

        pub(crate) fn hash_shallow_op<H: Hasher>(plan: &LogicalPlan, state: &mut H) {
            std::mem::discriminant(plan).hash(state);
            match plan {
                LogicalPlan::TableScan(spec) => spec.physical_hash(state),
                LogicalPlan::WithCtes { ctes, .. } => {
                    ctes.len().hash(state);
                    for cte in ctes {
                        cte.id.hash(state);
                        cte.materialized.hash(state);
                    }
                }
                $(LogicalPlan::$variant { $($shallow,)+ .. } => {
                    $($shallow.physical_hash(state);)+
                },)*
            }
        }
    };
}

for_each_plan_shallow_variant!(impl_plan_physical_identity);

#[inline]
pub fn physical_expr_eq(a: &Expr, b: &Expr) -> bool {
    a.physical_eq(b)
}

#[inline]
pub fn physical_expr_hash<H: Hasher>(e: &Expr, state: &mut H) {
    e.physical_hash(state);
}

#[inline]
pub(crate) fn physical_schema_eq(a: &Schema, b: &Schema) -> bool {
    a.physical_eq(b)
}

#[inline]
pub(crate) fn physical_schema_hash<H: Hasher>(s: &Schema, state: &mut H) {
    s.physical_hash(state);
}
