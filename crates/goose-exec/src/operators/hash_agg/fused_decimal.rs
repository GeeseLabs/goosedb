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

//! Single-pass fused decimal aggregation for small-group and global queries
//! containing adjusted decimal products such as `SUM(a * (1 - b))` and
//! `SUM(a * (1 - b) * (1 + c))`.
//!
//! Eliminates intermediate 128-bit vector materialization and upfront magnitude
//! scans by evaluating narrow 64-bit products and 4-lane per-group sums in one
//! pass while verifying physical magnitude bounds with an `or`-accumulator.
//! Any wide value, NULL, unsupported encoding, or `DecimalSum` wrap leaves all
//! accumulators untouched and falls back cleanly to the general evaluator.
//!
//! A column may be a dense 128-bit decimal, a dense 64-bit decimal (an `Int64`
//! vector whose schema field is `DECIMAL(p <= 18, s)`), a dictionary over either
//! of those, or a broadcast. Each chunk of rows is decoded into 64-bit
//! coefficients first; a contiguous 64-bit column is read in place.

use std::borrow::Cow;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::TypedAccCol;
use crate::operators::hash_agg::numeric::NumericAcc;
use crate::operators::hash_agg::numeric::wide_decimal::SMALL_DECIMAL_GROUPS;

pub const CHUNK_ROWS: usize = 4096;
const LANES: usize = 4;
const SLOTS: usize = SMALL_DECIMAL_GROUPS * LANES;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ColKey {
    id: ColumnId,
    qualifier: Option<String>,
    name: String,
    bound: Option<(usize, Option<i8>)>,
}

impl ColKey {
    fn from_expr(expr: &Expr) -> Option<Self> {
        let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = expr
        else {
            return None;
        };
        Some(Self {
            id: *id,
            qualifier: qualifier.clone(),
            name: name.clone(),
            bound: None,
        })
    }

    fn bind_schema(&mut self, schema: &goose_ir::Schema) {
        self.bound = schema
            .resolve_column(self.id, self.qualifier.as_deref(), &self.name)
            .map(|idx| {
                let narrow_scale = match schema
                    .fields()
                    .get(idx)
                    .and_then(|f| f.data_type.narrow_decimal_spec())
                {
                    Some((p, s)) if (0..=(p as i8)).contains(&s) => Some(s),
                    _ => None,
                };
                (idx, narrow_scale)
            });
    }

    /// Resolves the column's physical coefficients and decimal scale. Rejects NULLs,
    /// a length that differs from the batch, and dictionary codes out of range.
    fn resolve<'a>(&self, batch: &'a RowVector, use_bound: bool) -> Option<(ColInput<'a>, i8)> {
        let (idx, narrow_scale) = if use_bound {
            self.bound?
        } else {
            let idx =
                batch
                    .schema
                    .resolve_column(self.id, self.qualifier.as_deref(), &self.name)?;
            // A 64-bit physical decimal takes its precision and scale from the schema.
            let narrow_scale = match batch
                .schema
                .fields()
                .get(idx)?
                .data_type
                .narrow_decimal_spec()
            {
                Some((p, s)) if (0..=(p as i8)).contains(&s) => Some(s),
                _ => None,
            };
            (idx, narrow_scale)
        };
        let rows = batch.num_rows;
        match batch.columns.get(idx)? {
            Vector::Flat(FlatVector::Decimal128 {
                values,
                precision: p @ 1..=38,
                scale,
                nulls: None,
            }) if (0..=(*p as i8)).contains(scale) && values.len() == rows => {
                Some((ColInput::Dense128(values.as_slice()), *scale))
            }
            Vector::Flat(FlatVector::Int64 {
                values,
                nulls: None,
            }) if values.len() == rows => {
                Some((ColInput::Dense64(values.as_slice()), narrow_scale?))
            }
            Vector::Dictionary(dict) if dict.nulls.is_none() && dict.indices.len() == rows => {
                let indices = dict.indices.as_slice();
                let (values, scale) = match dict.values.as_ref() {
                    FlatVector::Decimal128 {
                        values,
                        precision: p @ 1..=38,
                        scale,
                        nulls: None,
                    } if (0..=(*p as i8)).contains(scale) => (
                        // An entry wider than 64 bits gets a magnitude that fails every
                        // bound, so only a row that references it rejects the batch.
                        Cow::Owned(
                            values
                                .iter()
                                .map(|&v| i64::try_from(v).unwrap_or(i64::MAX))
                                .collect::<Vec<_>>(),
                        ),
                        *scale,
                    ),
                    FlatVector::Int64 {
                        values,
                        nulls: None,
                    } => (Cow::Borrowed(values.as_slice()), narrow_scale?),
                    _ => return None,
                };
                let max_code = indices.iter().fold(0u32, |max, &code| max.max(code));
                if !indices.is_empty() && max_code as usize >= values.len() {
                    return None;
                }
                let mag_or = values.iter().fold(0u64, |acc, &v| acc | mag_bits_i64(v));
                Some((
                    ColInput::Dict64 {
                        indices,
                        values,
                        mag_or,
                    },
                    scale,
                ))
            }
            Vector::Constant(c) if c.len == rows => match *c.value() {
                ScalarValue::Decimal128(v, p @ 1..=38, scale)
                    if (0..=(p as i8)).contains(&scale) =>
                {
                    Some((ColInput::Const64(i64::try_from(v).ok()?), scale))
                }
                ScalarValue::Int64(v) => Some((ColInput::Const64(v), narrow_scale?)),
                _ => None,
            },
            _ => None,
        }
    }
}

/// Physical coefficients of one decimal column for a batch.
#[derive(Debug)]
enum ColInput<'a> {
    Dense128(&'a [i128]),
    Dense64(&'a [i64]),
    /// Every code is in range. `mag_or` combines the magnitude bits of all entries.
    Dict64 {
        indices: &'a [u32],
        values: Cow<'a, [i64]>,
        mag_or: u64,
    },
    Const64(i64),
}

impl ColInput<'_> {
    /// Decodes the coefficients of chunk `offset..offset + len` (positions into
    /// `rows` when it is non-empty). Returns `None` if any decoded coefficient has
    /// magnitude bits at or above `2^shift`.
    fn narrow_chunk<'b>(
        &'b self,
        rows: &[usize],
        offset: usize,
        len: usize,
        shift: u32,
        buf: &'b mut Vec<i64>,
    ) -> Option<&'b [i64]> {
        let fits = |bits: u64| bits >> shift == 0;
        buf.clear();
        let rows = if rows.is_empty() {
            None
        } else {
            Some(&rows[offset..offset + len])
        };
        match self {
            Self::Dense128(values) => {
                let mut or = 0u128;
                let mut narrow = |v: i128| {
                    or |= mag_bits(v);
                    v as i64
                };
                match rows {
                    None => buf.extend(values[offset..offset + len].iter().map(|&v| narrow(v))),
                    Some(rs) => buf.extend(rs.iter().map(|&r| narrow(values[r]))),
                }
                (or >> shift == 0).then_some(buf.as_slice())
            }
            Self::Dense64(values) => {
                let (chunk, or) = match rows {
                    None => {
                        let chunk = &values[offset..offset + len];
                        (
                            chunk,
                            chunk.iter().fold(0u64, |acc, &v| acc | mag_bits_i64(v)),
                        )
                    }
                    Some(rs) => {
                        let mut or = 0u64;
                        buf.extend(rs.iter().map(|&r| {
                            let v = values[r];
                            or |= mag_bits_i64(v);
                            v
                        }));
                        (buf.as_slice(), or)
                    }
                };
                fits(or).then_some(chunk)
            }
            Self::Dict64 {
                indices,
                values,
                mag_or,
            } => {
                let values: &[i64] = values;
                match rows {
                    None => buf.extend(
                        indices[offset..offset + len]
                            .iter()
                            .map(|&code| values[code as usize]),
                    ),
                    Some(rs) => buf.extend(rs.iter().map(|&r| values[indices[r] as usize])),
                }
                // Unreferenced entries may be wide; then check the referenced ones.
                let ok =
                    fits(*mag_or) || fits(buf.iter().fold(0u64, |acc, &v| acc | mag_bits_i64(v)));
                ok.then_some(buf.as_slice())
            }
            Self::Const64(v) => {
                if !fits(mag_bits_i64(*v)) {
                    return None;
                }
                buf.resize(len, *v);
                Some(buf.as_slice())
            }
        }
    }
}

/// Visit each chunk position with its accumulator slot: group lanes when `gids`
/// is present, otherwise the four lanes of the single group.
macro_rules! each_slot {
    ($gids:expr, $offset:expr, $len:expr, |$pos:ident, $slot:ident| $body:block) => {
        match $gids {
            Some(gids) => {
                let gs = &gids[$offset..$offset + $len];
                for $pos in 0..$len {
                    let $slot = gs[$pos] as usize * LANES + ($pos & 3);
                    $body
                }
            }
            None => {
                for $pos in 0..$len {
                    let $slot = $pos & 3;
                    $body
                }
            }
        }
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdjOp {
    Add,
    ConstSub,
    SubConst,
}

impl AdjOp {
    #[inline(always)]
    fn apply(self, x: i64, k: i64) -> i64 {
        match self {
            Self::Add => k.wrapping_add(x),
            Self::ConstSub => k.wrapping_sub(x),
            Self::SubConst => x.wrapping_sub(k),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AdjOperand {
    input: ColKey,
    op: AdjOp,
    literal: ScalarValue,
    intermediate_type: DataType,
}

impl AdjOperand {
    fn from_expr(expr: &Expr) -> Option<Self> {
        let Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            data_type,
        } = expr
        else {
            return None;
        };
        let (input, literal, adj_op) = match (left.as_ref(), right.as_ref()) {
            (Expr::Literal(k), x) => (
                ColKey::from_expr(x)?,
                k.clone(),
                if *op == BinaryOp::Add {
                    AdjOp::Add
                } else {
                    AdjOp::ConstSub
                },
            ),
            (x, Expr::Literal(k)) => (
                ColKey::from_expr(x)?,
                k.clone(),
                if *op == BinaryOp::Add {
                    AdjOp::Add
                } else {
                    AdjOp::SubConst
                },
            ),
            _ => return None,
        };
        Some(Self {
            input,
            op: adj_op,
            literal,
            intermediate_type: data_type.clone(),
        })
    }
}

#[derive(Clone, Debug)]
struct PlainTarget {
    col: ColKey,
    agg_indices: Vec<usize>,
}

#[derive(Clone, Debug)]
struct Step1Target {
    factor: ColKey,
    adj1: AdjOperand,
    output_type: DataType,
    agg_indices: Vec<usize>,
}

#[derive(Clone, Debug)]
struct Step2Target {
    factor: ColKey,
    adj1: AdjOperand,
    step1_type: DataType,
    adj2: AdjOperand,
    output_type: DataType,
    agg_indices: Vec<usize>,
}

#[derive(Clone, Debug)]
pub struct FusedDecimalPlan {
    /// Static input schema bound at compile time, when available.
    bound_schema: Option<std::sync::Arc<goose_ir::Schema>>,
    /// Optional primary 2-step chain `factor * adj1 * adj2`, along with any
    /// aggregates targeting `step1 = factor * adj1` and plain `factor`/`adj1`/`adj2`.
    chain2: Option<Chain2>,
    /// Standalone 1-step adjusted products (not folded into `chain2`).
    step1s: Vec<Step1Target>,
    /// Remaining plain decimal column aggregates (not folded into `chain2`/`step1s`).
    plains: Vec<PlainTarget>,
    /// `COUNT(*)` aggregate indices.
    count_stars: Vec<usize>,
}

#[derive(Clone, Debug)]
struct Chain2 {
    factor: ColKey,
    adj1: AdjOperand,
    step1_type: DataType,
    adj2: AdjOperand,
    step2_type: DataType,
    factor_aggs: Vec<usize>,
    adj1_aggs: Vec<usize>,
    adj2_aggs: Vec<usize>,
    step1_aggs: Vec<usize>,
    step2_aggs: Vec<usize>,
}

fn parse_step1(expr: &Expr) -> Option<(ColKey, AdjOperand, DataType)> {
    let Expr::BinaryExpr {
        left,
        op: BinaryOp::Mul,
        right,
        data_type,
    } = expr
    else {
        return None;
    };
    if !matches!(data_type, DataType::Decimal(1..=38, _)) {
        return None;
    }
    if let (Some(f), Some(adj)) = (ColKey::from_expr(left), AdjOperand::from_expr(right)) {
        return Some((f, adj, data_type.clone()));
    }
    if let (Some(adj), Some(f)) = (AdjOperand::from_expr(left), ColKey::from_expr(right)) {
        return Some((f, adj, data_type.clone()));
    }
    None
}

fn parse_step2(expr: &Expr) -> Option<(ColKey, AdjOperand, DataType, AdjOperand, DataType)> {
    let Expr::BinaryExpr {
        left,
        op: BinaryOp::Mul,
        right,
        data_type,
    } = expr
    else {
        return None;
    };
    if !matches!(data_type, DataType::Decimal(1..=38, _)) {
        return None;
    }
    if let (Some((f, adj1, s1_ty)), Some(adj2)) = (parse_step1(left), AdjOperand::from_expr(right))
    {
        return Some((f, adj1, s1_ty, adj2, data_type.clone()));
    }
    if let (Some(adj2), Some((f, adj1, s1_ty))) = (AdjOperand::from_expr(left), parse_step1(right))
    {
        return Some((f, adj1, s1_ty, adj2, data_type.clone()));
    }
    None
}

impl FusedDecimalPlan {
    #[cfg(feature = "test-utils")]
    pub fn compile(specs: &[AggSpec]) -> Option<Self> {
        Self::compile_with_schema(specs, None)
    }

    pub fn compile_with_schema(
        specs: &[AggSpec],
        input_schema: Option<&goose_ir::Schema>,
    ) -> Option<Self> {
        let mut plains: Vec<PlainTarget> = Vec::new();
        let mut step1s: Vec<Step1Target> = Vec::new();
        let mut step2s: Vec<Step2Target> = Vec::new();
        let mut count_stars: Vec<usize> = Vec::new();

        for (index, spec) in specs.iter().enumerate() {
            if spec.filter_expr.is_some() || spec.distinct || spec.func.is_extended() {
                return None;
            }
            if spec.func == AggFunc::Count && spec.arg_expr.is_none() {
                count_stars.push(index);
                continue;
            }
            if !matches!(spec.func, AggFunc::Sum | AggFunc::Avg)
                || !matches!(spec.input_type, DataType::Decimal(1..=38, _))
            {
                return None;
            }
            let expr = spec.arg_expr.as_ref()?;
            if let Some(col) = ColKey::from_expr(expr) {
                if let Some(existing) = plains.iter_mut().find(|p| p.col == col) {
                    existing.agg_indices.push(index);
                } else {
                    plains.push(PlainTarget {
                        col,
                        agg_indices: vec![index],
                    });
                }
            } else if let Some((factor, adj1, output_type)) = parse_step1(expr) {
                if output_type != spec.input_type {
                    return None;
                }
                if let Some(existing) = step1s
                    .iter_mut()
                    .find(|s| s.factor == factor && s.adj1 == adj1 && s.output_type == output_type)
                {
                    existing.agg_indices.push(index);
                } else {
                    step1s.push(Step1Target {
                        factor,
                        adj1,
                        output_type,
                        agg_indices: vec![index],
                    });
                }
            } else if let Some((factor, adj1, step1_type, adj2, output_type)) = parse_step2(expr) {
                if output_type != spec.input_type {
                    return None;
                }
                if let Some(existing) = step2s.iter_mut().find(|s| {
                    s.factor == factor
                        && s.adj1 == adj1
                        && s.step1_type == step1_type
                        && s.adj2 == adj2
                        && s.output_type == output_type
                }) {
                    existing.agg_indices.push(index);
                } else {
                    step2s.push(Step2Target {
                        factor,
                        adj1,
                        step1_type,
                        adj2,
                        output_type,
                        agg_indices: vec![index],
                    });
                }
            } else {
                return None;
            }
        }

        if step1s.is_empty() && step2s.is_empty() {
            return None;
        }
        // Keep one primary 2-step chain; multiple distinct 2-step chains fall back.
        if step2s.len() > 1 {
            return None;
        }
        let chain2 = step2s.pop().map(|s2| {
            let mut step1_aggs = Vec::new();
            step1s.retain(|s1| {
                if s1.factor == s2.factor && s1.adj1 == s2.adj1 && s1.output_type == s2.step1_type {
                    step1_aggs.extend_from_slice(&s1.agg_indices);
                    false
                } else {
                    true
                }
            });
            let take_plain = |target: &ColKey, plains: &mut Vec<PlainTarget>| -> Vec<usize> {
                if let Some(pos) = plains.iter().position(|p| &p.col == target) {
                    plains.remove(pos).agg_indices
                } else {
                    Vec::new()
                }
            };
            let factor_aggs = take_plain(&s2.factor, &mut plains);
            let adj1_aggs = if s2.adj1.input != s2.factor {
                take_plain(&s2.adj1.input, &mut plains)
            } else {
                Vec::new()
            };
            let adj2_aggs = if s2.adj2.input != s2.factor && s2.adj2.input != s2.adj1.input {
                take_plain(&s2.adj2.input, &mut plains)
            } else {
                Vec::new()
            };
            Chain2 {
                factor: s2.factor,
                adj1: s2.adj1,
                step1_type: s2.step1_type,
                adj2: s2.adj2,
                step2_type: s2.output_type,
                factor_aggs,
                adj1_aggs,
                adj2_aggs,
                step1_aggs,
                step2_aggs: s2.agg_indices,
            }
        });

        let mut plan = Self {
            bound_schema: input_schema.map(|s| std::sync::Arc::new(s.clone())),
            chain2,
            step1s,
            plains,
            count_stars,
        };
        if let Some(schema) = input_schema {
            if let Some(c2) = &mut plan.chain2 {
                c2.factor.bind_schema(schema);
                c2.adj1.input.bind_schema(schema);
                c2.adj2.input.bind_schema(schema);
            }
            for s1 in &mut plan.step1s {
                s1.factor.bind_schema(schema);
                s1.adj1.input.bind_schema(schema);
            }
            for p in &mut plan.plains {
                p.col.bind_schema(schema);
            }
        }
        Some(plan)
    }

    fn matches_bound_schema(&self, batch: &RowVector) -> bool {
        self.bound_schema.as_ref().is_some_and(|schema| {
            std::sync::Arc::ptr_eq(schema, &batch.schema)
                || schema.as_ref() == batch.schema.as_ref()
        })
    }
}

#[inline(always)]
pub fn mag_bits(v: i128) -> u128 {
    (v as u128) ^ ((v >> 127) as u128)
}

#[inline(always)]
fn mag_bits_i64(v: i64) -> u64 {
    (v as u64) ^ ((v >> 63) as u64)
}

fn validate_adj(
    adj: &AdjOperand,
    input_scale: i8,
    factor_scale: i8,
    output_type: &DataType,
    max_k: u128,
    max_in: u128,
    max_factor: u128,
) -> Option<(i64, i8)> {
    let (DataType::Decimal(ip @ 1..=38, is), DataType::Decimal(p @ 1..=38, s)) =
        (&adj.intermediate_type, output_type)
    else {
        return None;
    };
    let (constant, cs) = goose_ir::decimal::coefficient(&adj.literal)?;
    if !(0..=(*ip as i8)).contains(is)
        || !(0..=(*p as i8)).contains(s)
        || cs < 0
        || input_scale != *is
        || cs > *is
        || i16::from(factor_scale) + i16::from(*is) != i16::from(*s)
    {
        return None;
    }
    let constant = goose_ir::decimal::rescale(constant, cs, *is).ok()?;
    let k_mag = constant.unsigned_abs();
    if k_mag > max_k {
        return None;
    }
    let inner_bound = k_mag.checked_add(max_in)?;
    let inner_limit = 10u128.pow((*ip).into());
    let out_limit = 10u128.pow((*p).into());
    if inner_bound >= inner_limit {
        return None;
    }
    let prod_bound = max_factor.checked_mul(inner_bound)?;
    if prod_bound >= out_limit {
        return None;
    }
    let k_i64 = i64::try_from(constant).ok()?;
    Some((k_i64, *s))
}

fn collapse_lanes_i64(
    lanes: &[i64; SLOTS],
    num_groups: usize,
    out: &mut [i128; SMALL_DECIMAL_GROUPS],
) {
    for (g, dst) in out[..num_groups].iter_mut().enumerate() {
        let base = g * LANES;
        let sum = i128::from(lanes[base])
            + i128::from(lanes[base + 1])
            + i128::from(lanes[base + 2])
            + i128::from(lanes[base + 3]);
        *dst += sum;
    }
}

fn collapse_seen(lanes: &[u64; SLOTS], num_groups: usize, out: &mut [u64; SMALL_DECIMAL_GROUPS]) {
    for (g, dst) in out[..num_groups].iter_mut().enumerate() {
        let base = g * LANES;
        *dst += lanes[base] + lanes[base + 1] + lanes[base + 2] + lanes[base + 3];
    }
}

fn compute_group_counts(
    gids: Option<&[u32]>,
    count: usize,
    num_groups: usize,
) -> [u64; SMALL_DECIMAL_GROUPS] {
    let mut seen = [0u64; SMALL_DECIMAL_GROUPS];
    if let Some(gids) = gids {
        let mut lanes = [0u64; SLOTS];
        for (pos, &g) in gids[..count].iter().enumerate() {
            lanes[g as usize * LANES + (pos & 3)] += 1;
        }
        collapse_seen(&lanes, num_groups, &mut seen);
    } else {
        seen[0] = count as u64;
    }
    seen
}

/// Attempts to execute `plan` directly into `accs` without materializing any
/// intermediate vectors. Returns `true` if all aggregates were updated; returns
/// `false` with `accs` completely untouched on any fallback condition.
pub fn try_update(
    plan: &FusedDecimalPlan,
    accs: &mut ColumnarAccs,
    num_groups: usize,
    batch: &RowVector,
    gids: Option<&[u32]>,
    rows: &[usize],
    count: usize,
) -> bool {
    if count == 0 {
        return true;
    }
    if num_groups == 0 || num_groups > SMALL_DECIMAL_GROUPS {
        return false;
    }
    if let Some(g) = gids
        && g.len() < count
    {
        return false;
    }
    if !rows.is_empty() && rows.len() < count {
        return false;
    }

    // Validate all target accumulator columns upfront.
    let valid_numeric = |indices: &[usize]| {
        indices.iter().all(|&idx| {
            matches!(
                accs.cols.get(idx),
                Some(TypedAccCol::Numeric(
                    NumericAcc::DecimalSum { .. } | NumericAcc::DecimalLimbs { .. }
                ))
            )
        })
    };
    if !plan
        .count_stars
        .iter()
        .all(|&idx| matches!(accs.cols.get(idx), Some(TypedAccCol::Count(_))))
    {
        return false;
    }

    // Staged per-aggregate deltas: `(agg_indices_slice, delta_per_group)`.
    let mut staged: Vec<(&[usize], [i128; SMALL_DECIMAL_GROUPS])> = Vec::new();
    let mut seen_opt: Option<[u64; SMALL_DECIMAL_GROUPS]> = None;

    let use_bound = plan.matches_bound_schema(batch);

    // 1. Primary 2-step chain: `factor * adj1 * adj2`.
    // Bounds: |ep| <= 2^27, |d|, |t| <= 2^11, |k1|, |k2| <= 2^11 - 1
    // => |a1|, |a2| <= 4095, |dp| < 2^39, |ch| < 2^51, 4096 * |ch| < 2^63 - 1 = i64::MAX.
    if let Some(c2) = &plan.chain2 {
        if !valid_numeric(&c2.factor_aggs)
            || !valid_numeric(&c2.adj1_aggs)
            || !valid_numeric(&c2.adj2_aggs)
            || !valid_numeric(&c2.step1_aggs)
            || !valid_numeric(&c2.step2_aggs)
        {
            return false;
        }
        let Some((ep_col, ep_scale)) = c2.factor.resolve(batch, use_bound) else {
            return false;
        };
        let Some((d_col, d_scale)) = c2.adj1.input.resolve(batch, use_bound) else {
            return false;
        };
        let Some((t_col, t_scale)) = c2.adj2.input.resolve(batch, use_bound) else {
            return false;
        };
        const MAX_EP: u128 = 1 << 27;
        const MAX_IN: u128 = 1 << 11;
        const MAX_K: u128 = (1 << 11) - 1;
        let Some((k1, s1_scale)) = validate_adj(
            &c2.adj1,
            d_scale,
            ep_scale,
            &c2.step1_type,
            MAX_K,
            MAX_IN,
            MAX_EP,
        ) else {
            return false;
        };
        let max_dp = MAX_EP * (MAX_K + MAX_IN);
        let Some((k2, _s2_scale)) = validate_adj(
            &c2.adj2,
            t_scale,
            s1_scale,
            &c2.step2_type,
            MAX_K,
            MAX_IN,
            max_dp,
        ) else {
            return false;
        };
        let need_ep = !c2.factor_aggs.is_empty();
        let need_d = !c2.adj1_aggs.is_empty();
        let need_t = !c2.adj2_aggs.is_empty();
        let need_s1 = !c2.step1_aggs.is_empty();

        let mut delta_ep = [0i128; SMALL_DECIMAL_GROUPS];
        let mut delta_d = [0i128; SMALL_DECIMAL_GROUPS];
        let mut delta_t = [0i128; SMALL_DECIMAL_GROUPS];
        let mut delta_s1 = [0i128; SMALL_DECIMAL_GROUPS];
        let mut delta_s2 = [0i128; SMALL_DECIMAL_GROUPS];
        let mut seen = [0u64; SMALL_DECIMAL_GROUPS];
        let op1 = c2.adj1.op;
        let op2 = c2.adj2.op;

        let (mut ep_buf, mut d_buf, mut t_buf) = (Vec::new(), Vec::new(), Vec::new());
        let mut offset = 0usize;
        while offset < count {
            let len = (count - offset).min(CHUNK_ROWS);
            let mut l_ep = [0i64; SLOTS];
            let mut l_d = [0i64; SLOTS];
            let mut l_t = [0i64; SLOTS];
            let mut l_s1 = [0i64; SLOTS];
            let mut l_s2 = [0i64; SLOTS];
            let mut l_seen = [0u64; SLOTS];
            let (Some(eps), Some(ds), Some(ts)) = (
                ep_col.narrow_chunk(rows, offset, len, 27, &mut ep_buf),
                d_col.narrow_chunk(rows, offset, len, 11, &mut d_buf),
                t_col.narrow_chunk(rows, offset, len, 11, &mut t_buf),
            ) else {
                return false;
            };
            let (eps, ds, ts) = (&eps[..len], &ds[..len], &ts[..len]);
            each_slot!(gids, offset, len, |pos, slot| {
                let ep_i = eps[pos];
                let d_i = ds[pos];
                let t_i = ts[pos];
                let a1 = op1.apply(d_i, k1);
                let a2 = op2.apply(t_i, k2);
                let dp = ep_i.wrapping_mul(a1);
                let ch = dp.wrapping_mul(a2);
                if need_ep {
                    l_ep[slot] = l_ep[slot].wrapping_add(ep_i);
                }
                if need_d {
                    l_d[slot] = l_d[slot].wrapping_add(d_i);
                }
                if need_t {
                    l_t[slot] = l_t[slot].wrapping_add(t_i);
                }
                if need_s1 {
                    l_s1[slot] = l_s1[slot].wrapping_add(dp);
                }
                l_s2[slot] = l_s2[slot].wrapping_add(ch);
                l_seen[slot] += 1;
            });
            if need_ep {
                collapse_lanes_i64(&l_ep, num_groups, &mut delta_ep);
            }
            if need_d {
                collapse_lanes_i64(&l_d, num_groups, &mut delta_d);
            }
            if need_t {
                collapse_lanes_i64(&l_t, num_groups, &mut delta_t);
            }
            if need_s1 {
                collapse_lanes_i64(&l_s1, num_groups, &mut delta_s1);
            }
            collapse_lanes_i64(&l_s2, num_groups, &mut delta_s2);
            collapse_seen(&l_seen, num_groups, &mut seen);
            offset += len;
        }
        seen_opt = Some(seen);
        if need_ep {
            staged.push((&c2.factor_aggs, delta_ep));
        }
        if need_d {
            staged.push((&c2.adj1_aggs, delta_d));
        }
        if need_t {
            staged.push((&c2.adj2_aggs, delta_t));
        }
        if need_s1 {
            staged.push((&c2.step1_aggs, delta_s1));
        }
        staged.push((&c2.step2_aggs, delta_s2));
    }

    // 2. Standalone 1-step adjusted products: `factor * adj1`.
    // Bounds: |ep| <= 2^31, |d| <= 2^14, |k1| <= 2^14 - 1
    // => |a1| <= 2^15 - 1, |dp| < 2^46, 4096 * |dp| < 2^58 < i64::MAX.
    for s1 in &plan.step1s {
        if !valid_numeric(&s1.agg_indices) {
            return false;
        }
        let Some((ep_col, ep_scale)) = s1.factor.resolve(batch, use_bound) else {
            return false;
        };
        let Some((d_col, d_scale)) = s1.adj1.input.resolve(batch, use_bound) else {
            return false;
        };
        const MAX_EP: u128 = 1 << 31;
        const MAX_IN: u128 = 1 << 14;
        const MAX_K: u128 = (1 << 14) - 1;
        let Some((k1, _)) = validate_adj(
            &s1.adj1,
            d_scale,
            ep_scale,
            &s1.output_type,
            MAX_K,
            MAX_IN,
            MAX_EP,
        ) else {
            return false;
        };
        let mut delta = [0i128; SMALL_DECIMAL_GROUPS];
        let op1 = s1.adj1.op;
        let (mut ep_buf, mut d_buf) = (Vec::new(), Vec::new());
        let mut offset = 0usize;
        while offset < count {
            let len = (count - offset).min(CHUNK_ROWS);
            let mut lanes = [0i64; SLOTS];
            let (Some(eps), Some(ds)) = (
                ep_col.narrow_chunk(rows, offset, len, 31, &mut ep_buf),
                d_col.narrow_chunk(rows, offset, len, 14, &mut d_buf),
            ) else {
                return false;
            };
            let (eps, ds) = (&eps[..len], &ds[..len]);
            each_slot!(gids, offset, len, |pos, slot| {
                let dp = eps[pos].wrapping_mul(op1.apply(ds[pos], k1));
                lanes[slot] = lanes[slot].wrapping_add(dp);
            });
            collapse_lanes_i64(&lanes, num_groups, &mut delta);
            offset += len;
        }
        staged.push((&s1.agg_indices, delta));
    }

    // 3. Remaining plain decimal columns: |v| <= 2^50 => 4096 * |v| <= 2^62 < i64::MAX.
    for plain in &plan.plains {
        if !valid_numeric(&plain.agg_indices) {
            return false;
        }
        let Some((col, _)) = plain.col.resolve(batch, use_bound) else {
            return false;
        };
        let mut delta = [0i128; SMALL_DECIMAL_GROUPS];
        let mut buf = Vec::new();
        let mut offset = 0usize;
        while offset < count {
            let len = (count - offset).min(CHUNK_ROWS);
            let mut lanes = [0i64; SLOTS];
            let Some(vs) = col.narrow_chunk(rows, offset, len, 50, &mut buf) else {
                return false;
            };
            let vs = &vs[..len];
            each_slot!(gids, offset, len, |pos, slot| {
                lanes[slot] = lanes[slot].wrapping_add(vs[pos]);
            });
            collapse_lanes_i64(&lanes, num_groups, &mut delta);
            offset += len;
        }
        staged.push((&plain.agg_indices, delta));
    }

    let seen = seen_opt.unwrap_or_else(|| compute_group_counts(gids, count, num_groups));

    // Verify all `DecimalSum` targets will not wrap (even on any intermediate prefix)
    // before mutating ANY accumulator. Every staged value satisfies |v| < 2^51.
    let max_swing = (count as u128).saturating_mul(1u128 << 51);
    for &(indices, ref delta) in &staged {
        for &idx in indices {
            let TypedAccCol::Numeric(acc) = &accs.cols[idx] else {
                return false;
            };
            if !acc.can_commit_small_deltas(num_groups, delta, &seen, max_swing) {
                return false;
            }
        }
    }

    // Commit all staged numeric deltas and COUNT(*) counts atomically.
    for &(indices, ref delta) in &staged {
        for &idx in indices {
            let TypedAccCol::Numeric(acc) = &mut accs.cols[idx] else {
                unreachable!("validated above")
            };
            acc.commit_small_deltas(num_groups, delta, &seen);
        }
    }
    for &idx in &plan.count_stars {
        let TypedAccCol::Count(counts) = &mut accs.cols[idx] else {
            unreachable!("validated above")
        };
        for (dst, &n) in counts[..num_groups].iter_mut().zip(&seen[..num_groups]) {
            *dst += n;
        }
    }
    true
}
