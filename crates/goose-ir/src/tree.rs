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

use std::convert::Infallible;

use stacksafe::stacksafe;

use crate::error::IrError;
use crate::expr::Expr;
use crate::plan::LogicalPlan;

pub struct Transformed<T> {
    pub data: T,
    pub transformed: bool,
}

impl<T> Transformed<T> {
    pub fn yes(data: T) -> Self {
        Self {
            data,
            transformed: true,
        }
    }

    pub fn no(data: T) -> Self {
        Self {
            data,
            transformed: false,
        }
    }
}

#[stacksafe]
pub fn try_map_expr_children<E, F>(mut expr: Expr, mut f: F) -> Result<Transformed<Expr>, E>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>, E>,
{
    let mut changed = false;
    expr.try_for_each_child_mut(|child| {
        let result = f(child.take())?;
        changed |= result.transformed;
        *child = result.data;
        Ok(())
    })?;
    Ok(Transformed {
        data: expr,
        transformed: changed,
    })
}

pub fn map_expr_children<F>(expr: Expr, f: F) -> Result<Transformed<Expr>, IrError>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>, IrError>,
{
    try_map_expr_children(expr, f)
}

pub fn map_expr_children_infallible<F>(expr: Expr, mut f: F) -> Transformed<Expr>
where
    F: FnMut(Expr) -> Transformed<Expr>,
{
    match try_map_expr_children::<Infallible, _>(expr, |e| Ok(f(e))) {
        Ok(t) => t,
        Err(never) => match never {},
    }
}

#[stacksafe]
pub fn try_transform_expr_up<E, F>(expr: Expr, f: &mut F) -> Result<Transformed<Expr>, E>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>, E>,
{
    let children_res = try_map_expr_children(expr, |child| try_transform_expr_up(child, f))?;
    let self_res = f(children_res.data)?;
    Ok(Transformed {
        data: self_res.data,
        transformed: children_res.transformed || self_res.transformed,
    })
}

pub fn transform_expr_up<F>(expr: Expr, f: &mut F) -> Result<Transformed<Expr>, IrError>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>, IrError>,
{
    try_transform_expr_up(expr, f)
}

pub fn transform_expr_up_opt<F>(expr: Expr, f: &mut F) -> Option<Transformed<Expr>>
where
    F: FnMut(Expr) -> Option<Transformed<Expr>>,
{
    try_transform_expr_up(expr, &mut |e| f(e).ok_or(())).ok()
}

pub fn transform_expr_up_infallible<F>(expr: Expr, f: &mut F) -> Transformed<Expr>
where
    F: FnMut(Expr) -> Transformed<Expr>,
{
    match try_transform_expr_up::<Infallible, _>(expr, &mut |e| Ok(f(e))) {
        Ok(t) => t,
        Err(never) => match never {},
    }
}

#[stacksafe]
fn try_transform_expr_down<E, F>(expr: Expr, f: &mut F) -> Result<Transformed<Expr>, E>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>, E>,
{
    let self_res = f(expr)?;
    let children_res =
        try_map_expr_children(self_res.data, |child| try_transform_expr_down(child, f))?;
    Ok(Transformed {
        data: children_res.data,
        transformed: self_res.transformed || children_res.transformed,
    })
}

pub fn transform_expr_down_infallible<F>(expr: Expr, f: &mut F) -> Transformed<Expr>
where
    F: FnMut(Expr) -> Transformed<Expr>,
{
    match try_transform_expr_down::<Infallible, _>(expr, &mut |e| Ok(f(e))) {
        Ok(t) => t,
        Err(never) => match never {},
    }
}

#[stacksafe]
pub fn try_map_plan_children<E, F>(
    mut plan: LogicalPlan,
    mut f: F,
) -> Result<Transformed<LogicalPlan>, E>
where
    F: FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>, E>,
{
    let mut changed = false;
    plan.try_for_each_child_mut(|child| {
        let result = f(child.take())?;
        changed |= result.transformed;
        *child = result.data;
        Ok(())
    })?;
    Ok(Transformed {
        data: plan,
        transformed: changed,
    })
}

pub fn map_plan_children<F>(plan: LogicalPlan, f: F) -> Result<Transformed<LogicalPlan>, IrError>
where
    F: FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>, IrError>,
{
    try_map_plan_children(plan, f)
}

#[stacksafe]
fn try_transform_plan_up<E, F>(plan: LogicalPlan, f: &mut F) -> Result<Transformed<LogicalPlan>, E>
where
    F: FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>, E>,
{
    let children_res = try_map_plan_children(plan, |child| try_transform_plan_up(child, f))?;
    let self_res = f(children_res.data)?;
    Ok(Transformed {
        data: self_res.data,
        transformed: children_res.transformed || self_res.transformed,
    })
}

pub fn transform_plan_up<F>(
    plan: LogicalPlan,
    f: &mut F,
) -> Result<Transformed<LogicalPlan>, IrError>
where
    F: FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>, IrError>,
{
    try_transform_plan_up(plan, f)
}

pub fn transform_plan_up_infallible<F>(plan: LogicalPlan, f: &mut F) -> Transformed<LogicalPlan>
where
    F: FnMut(LogicalPlan) -> Transformed<LogicalPlan>,
{
    match try_transform_plan_up::<Infallible, _>(plan, &mut |p| Ok(f(p))) {
        Ok(t) => t,
        Err(never) => match never {},
    }
}

#[stacksafe]
fn try_transform_plan_down<E, F>(
    plan: LogicalPlan,
    f: &mut F,
) -> Result<Transformed<LogicalPlan>, E>
where
    F: FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>, E>,
{
    let self_res = f(plan)?;
    let children_res =
        try_map_plan_children(self_res.data, |child| try_transform_plan_down(child, f))?;
    Ok(Transformed {
        data: children_res.data,
        transformed: self_res.transformed || children_res.transformed,
    })
}

pub fn transform_plan_down_infallible<F>(plan: LogicalPlan, f: &mut F) -> Transformed<LogicalPlan>
where
    F: FnMut(LogicalPlan) -> Transformed<LogicalPlan>,
{
    match try_transform_plan_down::<Infallible, _>(plan, &mut |p| Ok(f(p))) {
        Ok(t) => t,
        Err(never) => match never {},
    }
}

fn try_transform_plan_exprs<E, F>(
    mut plan: LogicalPlan,
    f: &mut F,
) -> Result<Transformed<LogicalPlan>, E>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>, E>,
{
    let mut changed = false;
    plan.try_for_each_expression_mut(|child| {
        let result = f(child.take())?;
        changed |= result.transformed;
        *child = result.data;
        Ok(())
    })?;
    Ok(Transformed {
        data: plan,
        transformed: changed,
    })
}

pub fn transform_plan_exprs<F>(
    plan: LogicalPlan,
    f: &mut F,
) -> Result<Transformed<LogicalPlan>, IrError>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>, IrError>,
{
    try_transform_plan_exprs(plan, f)
}

pub fn transform_plan_exprs_opt<F>(plan: LogicalPlan, f: &mut F) -> Option<Transformed<LogicalPlan>>
where
    F: FnMut(Expr) -> Option<Transformed<Expr>>,
{
    try_transform_plan_exprs(plan, &mut |e| f(e).ok_or(())).ok()
}

pub fn transform_plan_exprs_infallible<F>(plan: LogicalPlan, f: &mut F) -> Transformed<LogicalPlan>
where
    F: FnMut(Expr) -> Transformed<Expr>,
{
    match try_transform_plan_exprs::<Infallible, _>(plan, &mut |e| Ok(f(e))) {
        Ok(t) => t,
        Err(never) => match never {},
    }
}
