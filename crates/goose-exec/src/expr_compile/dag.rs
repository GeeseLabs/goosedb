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

use std::fmt;
use std::sync::Arc;

use goose_function::BinaryOpEntry;
use goose_function::CompiledLikeMatcher;
use goose_function::CompiledRegexMatcher;
use goose_function::FuncRegistry;
use goose_function::ScalarFuncEntry;
use goose_function::UnaryOpEntry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::hash::TableMap;

use crate::ExecError;
use crate::expr_compile::filter::CompiledFilter;
use crate::expr_compile::matchers::CompiledInSet;
use crate::expr_compile::matchers::CompiledShortPrefix;
use crate::expr_compile::prepare;

pub(crate) type NodeId = usize;
pub(crate) type Block = Arc<DagBlock>;
pub type Binary = &'static BinaryOpEntry;
pub type Unary = &'static UnaryOpEntry;
pub type Scalar = &'static ScalarFuncEntry;

// Scalar equality normalizes zeros, decimal scales and equivalent variant encodings.
// Keep physical identities separate from keys used for SQL membership.
#[derive(PartialEq, Eq, Hash)]
pub enum ExactScalarKey {
    F32(u32),
    F64(u64),
    Variant(Vec<u8>),
    Typed(DataType, ScalarValue),
}

impl From<&ScalarValue> for ExactScalarKey {
    fn from(value: &ScalarValue) -> Self {
        match value {
            ScalarValue::Float32(v) => Self::F32(v.to_bits()),
            ScalarValue::Float64(v) => Self::F64(v.to_bits()),
            ScalarValue::Variant(v) => Self::Variant(v.as_bytes().to_vec()),
            v => Self::Typed(v.data_type(), v.clone()),
        }
    }
}

#[derive(PartialEq, Eq, Hash)]
struct NodeKey {
    kind: Kind,
    inputs: Vec<NodeId>,
    output_type: DataType,
    infallible: bool,
}

#[derive(PartialEq, Eq, Hash)]
enum Kind {
    Column(usize),
    Literal(ExactScalarKey),

    Unary(UnaryOp),
    Binary(BinaryOp),
    Cast(bool),

    IsNull(bool),
    Between(bool),

    ScalarFn(ScalarFunc),
    VariantFieldPath(Vec<String>, bool),

    InList(bool),
    LiteralIn(Vec<ExactScalarKey>, bool),
    ShortPrefixIn(usize, Vec<ExactScalarKey>, bool),

    Pattern(ScalarFunc, bool, Arc<[ExactScalarKey]>),
}

pub struct Adjustment {
    pub slot: usize,
    pub literal: ScalarValue,
    pub inner: Binary,
    pub left_constant: bool,
    pub inner_type: DataType,
    pub mul: Binary,
    pub factor_first: bool,
}

pub enum Op {
    Column(usize),
    Literal(ScalarValue),

    Unary(Unary),
    Binary(Binary),
    Cast(bool),

    IsNull(bool),
    NullIfValidity(bool),
    Between {
        negated: bool,
    },

    ScalarFn(Scalar),
    ExternalScalar(usize, goose_ir::NullHandling, bool),
    VariantFieldPath(Vec<String>, bool),
    AdjustedDecimalProduct(Adjustment),

    InList(bool),
    LiteralIn(CompiledInSet),
    ShortPrefixIn(CompiledShortPrefix, Block),

    CompiledLike(CompiledLikeMatcher),
    CompiledRegex(CompiledRegexMatcher),

    Guard(Binary, Block),
    Coalesce(Vec<Block>),
    Try(Block),
    Case {
        operand: Option<Block>,
        branches: Vec<(Block, Block)>,
        otherwise: Option<Block>,
        simple: Option<CompiledFilter>,
    },
}

#[derive(Clone)]
pub struct DagNode {
    pub op: Arc<Op>,
    pub inputs: Vec<NodeId>,
    pub output_type: DataType,
    pub infallible: bool,
    pub active_safe: bool,
    pub uses: u32,
    pub node_count: usize,
}

pub struct DagBlock {
    pub nodes: Vec<DagNode>,
    pub outputs: Vec<NodeId>,
    pub used_slots: Vec<usize>,
}

impl fmt::Debug for DagBlock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DagBlock")
            .field("nodes", &self.nodes.len())
            .field("outputs", &self.outputs)
            .field("used_slots", &self.used_slots)
            .finish()
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CompileOptions {
    pub trust_decimal_precision: bool,
    #[cfg(feature = "test-utils")]
    pub specialize: bool,
}

impl Default for CompileOptions {
    fn default() -> Self {
        Self {
            trust_decimal_precision: true,
            #[cfg(feature = "test-utils")]
            specialize: true,
        }
    }
}

impl CompileOptions {
    pub(crate) fn untrusted_decimals() -> Self {
        Self {
            trust_decimal_precision: false,
            #[cfg(feature = "test-utils")]
            specialize: true,
        }
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn unspecialized() -> Self {
        Self {
            trust_decimal_precision: false,
            specialize: false,
        }
    }

    fn allow_specializations(self) -> bool {
        #[cfg(feature = "test-utils")]
        {
            self.specialize
        }
        #[cfg(not(feature = "test-utils"))]
        {
            true
        }
    }
}

impl DagBlock {
    pub(crate) fn schedule_bytes(&self) -> usize {
        size_of::<Self>()
            + self.nodes.capacity() * size_of::<DagNode>()
            + (self.outputs.capacity()
                + self.used_slots.capacity()
                + self
                    .nodes
                    .iter()
                    .map(|n| n.inputs.capacity())
                    .sum::<usize>())
                * size_of::<usize>()
    }

    #[stacksafe::stacksafe]
    pub fn approx_memory_bytes(&self, seen: &mut goose_ir::hash::TableSet<usize>) -> usize {
        let mut bytes = self.schedule_bytes();
        for node in &self.nodes {
            if !seen.insert(Arc::as_ptr(&node.op) as usize) {
                continue;
            }
            bytes += size_of::<Op>();
            bytes += match node.op.as_ref() {
                Op::Literal(ScalarValue::Utf8(s)) => s.capacity(),
                Op::Literal(ScalarValue::Binary(b)) => b.capacity(),
                Op::Literal(ScalarValue::Variant(v)) => v.as_bytes().len(),
                Op::LiteralIn(set) => set.approx_memory_bytes(),
                Op::ShortPrefixIn(set, fallback) => {
                    set.approx_memory_bytes() + fallback.approx_memory_bytes(seen)
                }
                Op::CompiledLike(m) => m.approx_memory_bytes(),
                Op::CompiledRegex(m) => m.approx_memory_bytes(),
                Op::VariantFieldPath(path, _) => {
                    path.capacity() * size_of::<String>()
                        + path.iter().map(String::capacity).sum::<usize>()
                }
                Op::Guard(_, b) | Op::Try(b) => b.approx_memory_bytes(seen),
                Op::Coalesce(rest) => {
                    rest.capacity() * size_of::<Block>()
                        + rest
                            .iter()
                            .map(|b| b.approx_memory_bytes(seen))
                            .sum::<usize>()
                }
                Op::Case {
                    operand,
                    branches,
                    otherwise,
                    simple,
                } => {
                    branches.capacity() * size_of::<(Block, Block)>()
                        + operand
                            .iter()
                            .chain(otherwise)
                            .chain(branches.iter().flat_map(|(w, t)| [w, t]))
                            .map(|b| b.approx_memory_bytes(seen))
                            .sum::<usize>()
                        + simple
                            .as_ref()
                            .map_or(0, CompiledFilter::approx_memory_bytes)
                }
                _ => 0,
            };
        }
        bytes
    }

    #[stacksafe::stacksafe]
    pub(crate) fn has_matchers(&self) -> bool {
        self.nodes.iter().any(|node| match node.op.as_ref() {
            Op::LiteralIn(_)
            | Op::ShortPrefixIn(_, _)
            | Op::CompiledLike(_)
            | Op::CompiledRegex(_) => true,
            Op::Guard(_, b) | Op::Try(b) => b.has_matchers(),
            Op::Coalesce(rest) => rest.iter().any(|b| b.has_matchers()),
            Op::Case {
                operand,
                branches,
                otherwise,
                ..
            } => operand
                .iter()
                .chain(otherwise)
                .chain(branches.iter().flat_map(|(w, t)| [w, t]))
                .any(|b| b.has_matchers()),
            _ => false,
        })
    }

    pub(crate) fn compile_with_options(
        exprs: &[Expr],
        schema: &Schema,
        options: CompileOptions,
        bindings: Option<&mut super::external::Bindings<'_>>,
    ) -> exn::Result<Block, ExecError> {
        let mut patterns = TableMap::default();
        Self::compile_with_patterns(exprs, schema, options, bindings, &mut patterns)
    }

    fn compile_with_patterns(
        exprs: &[Expr],
        schema: &Schema,
        options: CompileOptions,
        bindings: Option<&mut super::external::Bindings<'_>>,
        patterns: &mut TableMap<Kind, Option<Arc<Op>>>,
    ) -> exn::Result<Block, ExecError> {
        let mut builder = Builder {
            schema,
            options,
            bindings,
            nodes: Vec::new(),
            ids: TableMap::default(),
            patterns,
        };
        let outputs = builder.many(exprs)?;
        if options.allow_specializations() {
            Ok(Self::fuse_products(builder.nodes, outputs))
        } else {
            Ok(Self::new(builder.nodes, outputs))
        }
    }

    // Fuse only after physical interning. The two binary keys already include
    // the slot, exact literal, operand order, intermediate and result types.
    // A shared adjustment (including a repeated sibling) stays materialized.
    fn fuse_products(mut nodes: Vec<DagNode>, mut outputs: Vec<NodeId>) -> Block {
        let mut uses = vec![0u32; nodes.len()];
        for &id in nodes.iter().flat_map(|n| &n.inputs).chain(&outputs) {
            uses[id] += 1;
        }
        let mut changed = false;
        for i in 0..nodes.len() {
            let Op::Binary(mul) = nodes[i].op.as_ref() else {
                continue;
            };
            let mul = *mul;
            if mul.op != BinaryOp::Mul || !matches!(nodes[i].output_type, DataType::Decimal(..)) {
                continue;
            }
            for first in [true, false] {
                let factor = nodes[i].inputs[usize::from(!first)];
                let inner = nodes[i].inputs[usize::from(first)];
                let adjust = &nodes[inner];
                if uses[inner] != 1 || (!first && !adjust.infallible && !nodes[factor].infallible) {
                    continue;
                }
                let Op::Binary(entry) = adjust.op.as_ref() else {
                    continue;
                };
                if !matches!(entry.op, BinaryOp::Add | BinaryOp::Sub) {
                    continue;
                }
                let a = adjust.inputs[0];
                let b = adjust.inputs[1];
                let (col, slot, k, literal, left_constant) =
                    match (nodes[a].op.as_ref(), nodes[b].op.as_ref()) {
                        (Op::Column(slot), Op::Literal(v)) => (a, *slot, b, v, false),
                        (Op::Literal(v), Op::Column(slot)) => (b, *slot, a, v, true),
                        _ => continue,
                    };
                if goose_ir::decimal::coefficient(literal).is_none()
                    || goose_ir::decimal::parts(&nodes[col].output_type).is_none()
                {
                    continue;
                }
                let op = Op::AdjustedDecimalProduct(Adjustment {
                    slot,
                    literal: literal.clone(),
                    inner: entry,
                    left_constant,
                    inner_type: adjust.output_type.clone(),
                    mul,
                    factor_first: first,
                });
                nodes[i].op = Arc::new(op);
                nodes[i].inputs = vec![factor, col];
                uses[inner] = 0;
                uses[k] -= 1;
                changed = true;
                break;
            }
        }
        if changed {
            let mut ids = vec![0; nodes.len()];
            let mut next = 0;
            let mut kept = 0;
            nodes.retain_mut(|node| {
                let old = next;
                next += 1;
                if uses[old] == 0 {
                    return false;
                }
                for id in &mut node.inputs {
                    *id = ids[*id];
                }
                ids[old] = kept;
                kept += 1;
                true
            });
            for id in &mut outputs {
                *id = ids[*id];
            }
        }
        Self::new(nodes, outputs)
    }

    pub fn new(mut nodes: Vec<DagNode>, outputs: Vec<NodeId>) -> Block {
        let mut used_slots = Vec::new();
        for i in 0..nodes.len() {
            let (prev, tail) = nodes.split_at_mut(i);
            let node = &mut tail[0];
            node.uses = 0;
            for &input in &node.inputs {
                prev[input].uses += 1;
            }
            let mut include = |b: &Block| used_slots.extend_from_slice(&b.used_slots);
            match node.op.as_ref() {
                Op::Column(slot) => used_slots.push(*slot),
                Op::AdjustedDecimalProduct(a) => used_slots.push(a.slot),
                Op::ShortPrefixIn(_, b) | Op::Guard(_, b) | Op::Try(b) => include(b),
                Op::Coalesce(rest) => rest.iter().for_each(include),
                Op::Case {
                    operand,
                    branches,
                    otherwise,
                    ..
                } => {
                    for b in operand.iter().chain(otherwise) {
                        include(b);
                    }
                    for (w, t) in branches {
                        include(w);
                        include(t);
                    }
                }
                _ => {}
            }
        }
        for &id in &outputs {
            nodes[id].uses += 1;
        }
        used_slots.sort_unstable();
        used_slots.dedup();
        Arc::new(Self {
            nodes,
            outputs,
            used_slots,
        })
    }
}

struct Builder<'a, 'b, 'c> {
    bindings: Option<&'b mut super::external::Bindings<'c>>,
    schema: &'a Schema,
    options: CompileOptions,
    nodes: Vec<DagNode>,
    ids: TableMap<NodeKey, NodeId>,
    patterns: &'b mut TableMap<Kind, Option<Arc<Op>>>,
}

pub fn binary(op: BinaryOp) -> Binary {
    FuncRegistry::get()
        .binary(op)
        .expect("checked binary operator")
}

pub fn literal(e: &Expr) -> Option<&ScalarValue> {
    if let Expr::Literal(v) = e {
        Some(v)
    } else {
        None
    }
}

pub fn text(e: &Expr) -> Option<&str> {
    if let ScalarValue::Utf8(v) = literal(e)? {
        Some(v)
    } else {
        None
    }
}

pub fn literals(list: &[Expr]) -> Option<Vec<ExactScalarKey>> {
    list.iter()
        .map(|e| literal(e).map(ExactScalarKey::from))
        .collect()
}

pub fn pattern(func: ScalarFunc, args: &[Expr], lower: bool) -> Option<Op> {
    let pattern = text(args.first()?)?;
    let tail = &args[1..];
    fn flags(args: &[Expr]) -> Option<&str> {
        match args {
            [] => Some(""),
            [arg] => text(arg),
            _ => None,
        }
    }
    if func == ScalarFunc::Like {
        let escape = match tail {
            [] => None,
            [e] => Some(text(e)?),
            _ => return None,
        };
        return CompiledLikeMatcher::try_new(pattern, escape, lower).map(Op::CompiledLike);
    }
    let (extra, flags) = match (func, tail) {
        (ScalarFunc::RegexpMatches, _) => (None, flags(tail)?),
        (ScalarFunc::RegexpExtract, []) => (None, ""),
        (ScalarFunc::RegexpExtract | ScalarFunc::RegexpReplace, [v, rest @ ..]) => {
            (Some(literal(v)?), flags(rest)?)
        }
        _ => return None,
    };
    CompiledRegexMatcher::try_new(func, pattern, flags, extra).map(Op::CompiledRegex)
}

impl Builder<'_, '_, '_> {
    fn slot(&self, expr: &Expr) -> Option<usize> {
        let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = expr
        else {
            return None;
        };
        self.schema.resolve_column(*id, qualifier.as_deref(), name)
    }

    fn many(&mut self, exprs: &[Expr]) -> exn::Result<Vec<NodeId>, ExecError> {
        exprs.iter().map(|e| self.lower(e)).collect()
    }

    fn nested(&mut self, expr: &Expr) -> exn::Result<Block, ExecError> {
        DagBlock::compile_with_patterns(
            std::slice::from_ref(expr),
            self.schema,
            self.options,
            self.bindings.as_deref_mut(),
            self.patterns,
        )
    }

    fn expr_is_infallible(&self, expr: &Expr) -> bool {
        goose_function::expr_is_infallible(expr, Some(self.schema))
            && (self.options.trust_decimal_precision || !prepare::expr_may_compute_decimal(expr))
    }

    pub fn insert(
        &mut self,
        expr: &Expr,
        inputs: Vec<NodeId>,
        kind: Option<Kind>,
        op: impl Into<Arc<Op>>,
    ) -> NodeId {
        let output_type = expr.get_type();
        let infallible = self.expr_is_infallible(expr);
        let id = self.nodes.len();
        if let Some(kind) = kind {
            let key = NodeKey {
                kind,
                inputs: inputs.clone(),
                output_type: output_type.clone(),
                infallible,
            };
            if let Some(&existing) = self.ids.get(&key) {
                return existing;
            }
            self.ids.insert(key, id);
        }
        let op: Arc<Op> = op.into();
        let active_safe = infallible
            || prepare::active_safe_filter_expr(expr, self.schema)
            || matches!(op.as_ref(), Op::CompiledRegex(_)) && self.nodes[inputs[0]].infallible;
        let nested_size = |b: &Block| b.nodes[b.outputs[0]].node_count;
        let nested = match op.as_ref() {
            Op::Guard(_, rhs) | Op::Try(rhs) => nested_size(rhs),
            Op::Coalesce(args) => args.iter().map(nested_size).sum(),
            Op::Case {
                operand,
                branches,
                otherwise,
                ..
            } => {
                operand
                    .iter()
                    .chain(otherwise)
                    .map(nested_size)
                    .sum::<usize>()
                    + branches
                        .iter()
                        .map(|(w, t)| nested_size(w) + nested_size(t))
                        .sum::<usize>()
            }
            _ => 0,
        };
        let node_count = inputs.iter().fold(1 + nested, |count, &i| {
            count.saturating_add(self.nodes[i].node_count)
        });
        self.nodes.push(DagNode {
            node_count,
            op,
            inputs,
            output_type,
            infallible,
            active_safe,
            uses: 0,
        });
        id
    }

    #[stacksafe::stacksafe]
    fn lower(&mut self, e: &Expr) -> exn::Result<NodeId, ExecError> {
        let reg = FuncRegistry::get();
        let (kind, inputs, op) = match e {
            Expr::Column { .. } => {
                let slot = self.slot(e).expect("validated column");
                (Kind::Column(slot), vec![], Op::Column(slot))
            }
            Expr::Literal(v) => (Kind::Literal(v.into()), vec![], Op::Literal(v.clone())),
            Expr::ExternalScalar { udf, args } => {
                let inputs = self.many(args)?;
                let Some(bindings) = self.bindings.as_deref_mut() else {
                    exn::bail!(ExecError::new(
                        goose_ir::ErrorCode::NotSupported,
                        "External scalar outside a registered pipeline"
                    ));
                };
                let call = bindings
                    .registry
                    .restore(udf, bindings.worker)
                    .map_err(super::external::exec_error)?;
                let slot = bindings.calls.len();
                bindings.calls.push(call);
                return Ok(self.insert(
                    e,
                    inputs,
                    None,
                    Op::ExternalScalar(slot, udf.null_handling, udf.nullable),
                ));
            }
            Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } => {
                let try_cast = matches!(e, Expr::TryCast { .. });
                (
                    Kind::Cast(try_cast),
                    vec![self.lower(expr)?],
                    Op::Cast(try_cast),
                )
            }
            Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
                let neg = matches!(e, Expr::IsNotNull(_));
                // A validity-only consumer can use the keep mask directly,
                // without materializing masked broadcast values or codes.
                if self.options.allow_specializations()
                    && let Expr::ScalarFunction {
                        func: ScalarFunc::NullIf,
                        args,
                        ..
                    } = expr.as_ref()
                    && let [left, right] = args.as_slice()
                    && left.get_type() == right.get_type()
                    && left.get_type() == expr.get_type()
                    && !matches!(expr.get_type(), DataType::Null | DataType::Variant)
                {
                    (Kind::IsNull(neg), self.many(args)?, Op::NullIfValidity(neg))
                } else {
                    (Kind::IsNull(neg), vec![self.lower(expr)?], Op::IsNull(neg))
                }
            }
            Expr::UnaryExpr { op, expr, .. } => (
                Kind::Unary(*op),
                vec![self.lower(expr)?],
                Op::Unary(reg.unary(*op).expect("checked unary operator")),
            ),
            Expr::BinaryExpr {
                left, op, right, ..
            } => {
                if matches!(op, BinaryOp::And | BinaryOp::Or)
                    && (right.contains_external() || !self.expr_is_infallible(right))
                {
                    let lhs = self.lower(left)?;
                    let rhs = self.nested(right)?;
                    return Ok(self.insert(e, vec![lhs], None, Op::Guard(binary(*op), rhs)));
                }
                (
                    Kind::Binary(*op),
                    vec![self.lower(left)?, self.lower(right)?],
                    Op::Binary(binary(*op)),
                )
            }
            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => (
                Kind::Between(*negated),
                vec![self.lower(expr)?, self.lower(low)?, self.lower(high)?],
                Op::Between { negated: *negated },
            ),
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                if self.options.allow_specializations()
                    && let Some(prefix) =
                        CompiledShortPrefix::try_new(expr, list, *negated, self.schema)
                {
                    let Expr::ScalarFunction { args, .. } = expr.as_ref() else {
                        unreachable!()
                    };
                    let mut keys = literals(&args[1..]).unwrap();
                    keys.extend(literals(list).unwrap());
                    let kind = Kind::ShortPrefixIn(prefix.slot, keys, *negated);
                    let fallback = self.nested_in(expr, list, *negated, e)?;
                    return Ok(self.insert(
                        e,
                        vec![],
                        Some(kind),
                        Op::ShortPrefixIn(prefix, fallback),
                    ));
                }
                return self.lower_in(expr, list, *negated, e);
            }
            Expr::ScalarFunction { func, args, .. } => {
                if self.options.allow_specializations()
                    && matches!(
                        func,
                        ScalarFunc::VariantGetField | ScalarFunc::VariantGetFieldStr
                    )
                    && matches!(
                        args.first(),
                        Some(Expr::ScalarFunction {
                            func: ScalarFunc::VariantGetField,
                            ..
                        })
                    )
                    && let Some((root, fields, as_text)) = e.exact_variant_path()
                    && fields.len() > 1
                {
                    let input = self.lower(root)?;
                    return Ok(self.insert(
                        e,
                        vec![input],
                        Some(Kind::VariantFieldPath(fields.clone(), as_text)),
                        Op::VariantFieldPath(fields, as_text),
                    ));
                }
                if *func == ScalarFunc::Coalesce
                    && args
                        .iter()
                        .skip(1)
                        .any(|a| a.contains_external() || !a.is_infallible())
                {
                    let first = self.lower(&args[0])?;
                    let rest = args[1..]
                        .iter()
                        .map(|a| self.nested(a))
                        .collect::<exn::Result<_, ExecError>>()?;
                    return Ok(self.insert(e, vec![first], None, Op::Coalesce(rest)));
                }
                let entry = reg.scalar(*func).expect("checked scalar function");
                // Flatten left-associative `a || b || c || ...` chains into a single N-ary
                // ConcatStrict evaluation (never crossing `Expr::Try` or right-nested groups),
                // preserving exact left-to-right overflow-before-later-NULL semantics while
                // eliminating intermediate vectors and scratch copies.
                if self.options.allow_specializations()
                    && *func == ScalarFunc::ConcatStrict
                    && args.len() == 2
                    && matches!(
                        &args[0],
                        Expr::ScalarFunction {
                            func: ScalarFunc::ConcatStrict,
                            args: inner,
                            ..
                        } if inner.len() == 2
                    )
                {
                    let mut flat_args = Vec::new();
                    fn collect_concat_strict<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
                        if let Expr::ScalarFunction {
                            func: ScalarFunc::ConcatStrict,
                            args,
                            ..
                        } = expr
                            && args.len() == 2
                        {
                            collect_concat_strict(&args[0], out);
                            out.push(&args[1]);
                        } else {
                            out.push(expr);
                        }
                    }
                    collect_concat_strict(e, &mut flat_args);
                    let inputs = flat_args
                        .into_iter()
                        .map(|arg| self.lower(arg))
                        .collect::<exn::Result<Vec<_>, ExecError>>()?;
                    return Ok(self.insert(
                        e,
                        inputs,
                        Some(Kind::ScalarFn(*func)),
                        Op::ScalarFn(entry),
                    ));
                }
                if self.options.allow_specializations()
                    && matches!(
                        func,
                        ScalarFunc::Like
                            | ScalarFunc::RegexpMatches
                            | ScalarFunc::RegexpExtract
                            | ScalarFunc::RegexpReplace
                    )
                    && let [input, tail @ ..] = args.as_slice()
                    && let Some(keys) = literals(tail)
                {
                    let (source, lower) = match input {
                        Expr::ScalarFunction {
                            func: ScalarFunc::Lower,
                            args,
                            ..
                        } if *func == ScalarFunc::Like && args.len() == 1 => (&args[0], true),
                        _ => (input, false),
                    };
                    let keys: Arc<[ExactScalarKey]> = keys.into();
                    let compiled = self
                        .patterns
                        .entry(Kind::Pattern(*func, lower, keys.clone()))
                        .or_insert_with(|| pattern(*func, tail, lower).map(Arc::new))
                        .clone();
                    if let Some(op) = compiled {
                        let id = self.lower(source)?;
                        return Ok(self.insert(
                            e,
                            vec![id],
                            Some(Kind::Pattern(*func, lower, keys)),
                            op,
                        ));
                    }
                }
                let inputs = self.many(args)?;
                if !e.intrinsic_properties().can_cse() {
                    return Ok(self.insert(e, inputs, None, Op::ScalarFn(entry)));
                }
                (Kind::ScalarFn(*func), inputs, Op::ScalarFn(entry))
            }
            Expr::Try(inner) => {
                if inner.contains_external() && !inner.is_deterministic_scalar() {
                    exn::bail!(ExecError::new(
                        goose_ir::ErrorCode::NotSupported,
                        "Cannot replay volatile external scalar under TRY"
                    ));
                }
                let block = self.nested(inner)?;
                return Ok(self.insert(e, vec![], None, Op::Try(block)));
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                let operand = operand.as_deref().map(|v| self.nested(v)).transpose()?;
                let branches = when_then
                    .iter()
                    .map(|(w, t)| Ok((self.nested(w)?, self.nested(t)?)))
                    .collect::<exn::Result<Vec<_>, ExecError>>()?;
                let otherwise = else_expr.as_deref().map(|v| self.nested(v)).transpose()?;
                let simple = if self.options.allow_specializations()
                    && operand.is_none()
                    && let [(w, t)] = when_then.as_slice()
                    && prepare::simple_predicate(w)
                    && matches!(t, Expr::Column { .. } | Expr::Literal(_))
                    && t.get_type() == e.get_type()
                    && else_expr.as_deref().is_none_or(|v| {
                        matches!(v, Expr::Literal(_)) && v.get_type() == e.get_type()
                    })
                    // Variant assembly needs decoded arena admission in assemble_case.
                    && !matches!(e.get_type(), DataType::Null | DataType::Variant)
                {
                    Some(CompiledFilter::compile(&branches[0].0))
                } else {
                    None
                };
                return Ok(self.insert(
                    e,
                    vec![],
                    None,
                    Op::Case {
                        operand,
                        branches,
                        otherwise,
                        simple,
                    },
                ));
            }
            _ => exn::bail!(ExecError::invalid_sql(
                "Expected a checked scalar expression"
            )),
        };
        Ok(self.insert(e, inputs, Some(kind), op))
    }

    fn lower_in(
        &mut self,
        input: &Expr,
        list: &[Expr],
        negated: bool,
        e: &Expr,
    ) -> exn::Result<NodeId, ExecError> {
        let id = self.lower(input)?;
        if self.options.allow_specializations()
            && let Some(keys) = literals(list)
        {
            let key = NodeKey {
                kind: Kind::LiteralIn(keys, negated),
                inputs: vec![id],
                output_type: e.get_type(),
                infallible: self.expr_is_infallible(e),
            };
            if let Some(&existing) = self.ids.get(&key) {
                return Ok(existing);
            }
            if let Some(set) = CompiledInSet::try_new(&input.get_type(), list, negated) {
                return Ok(self.insert(e, key.inputs, Some(key.kind), Op::LiteralIn(set)));
            }
        }
        let mut inputs = vec![id];
        inputs.extend(self.many(list)?);
        Ok(self.insert(e, inputs, Some(Kind::InList(negated)), Op::InList(negated)))
    }

    fn nested_in(
        &mut self,
        input: &Expr,
        list: &[Expr],
        negated: bool,
        e: &Expr,
    ) -> exn::Result<Block, ExecError> {
        let mut builder = Builder {
            schema: self.schema,
            options: self.options,
            bindings: self.bindings.as_deref_mut(),
            nodes: Vec::new(),
            ids: TableMap::default(),
            patterns: self.patterns,
        };
        let output = builder.lower_in(input, list, negated, e)?;
        Ok(DagBlock::new(builder.nodes, vec![output]))
    }
}
