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

mod join;
mod sink;

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use goose_common::error::IrError;
use goose_types::ColumnId;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;
pub use join::*;
pub use sink::*;

use crate::expr::Expr;
use crate::expr::ScalarFunc;

/// Advisory membership from a completed exchange. An exact set is indexed from a
/// word-aligned signed base; a Bloom set hashes every key into a power-of-two ring.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ScanKeySet {
    pub slot: usize,
    pub base: i64,
    pub max: i64,
    pub is_bloom: bool,
    pub words: Arc<Vec<u64>>,
}

/// Which length of a variable-width value a scan projection returns.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
#[rkyv(derive(Debug))]
pub enum LengthKind {
    /// Byte length (`OCTET_LENGTH`, and `LENGTH` of binary values).
    Byte,
    /// Unicode scalar count (`LENGTH` of UTF-8 text).
    Char,
}

impl LengthKind {
    /// Whether this length kind can be computed for `data_type`.
    pub fn supports_type(self, data_type: &DataType) -> bool {
        matches!(
            (self, data_type),
            (Self::Char, DataType::Utf8) | (Self::Byte, DataType::Utf8 | DataType::Binary)
        )
    }

    /// Length projection kind for a SQL length function over `data_type`, when supported.
    pub fn for_scalar_function(func: ScalarFunc, data_type: &DataType) -> Option<Self> {
        let kind = match func {
            ScalarFunc::Length => match data_type {
                DataType::Utf8 => Self::Char,
                DataType::Binary => Self::Byte,
                _ => return None,
            },
            ScalarFunc::OctetLength => match data_type {
                DataType::Utf8 | DataType::Binary => Self::Byte,
                _ => return None,
            },
            _ => return None,
        };
        Some(kind)
    }
}

/// A virtual scan output returning the length of one variable-width column.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct LengthProjection {
    /// Column index in the table schema.
    #[rkyv(with = crate::rkyv_ext::UsizeAsU64)]
    pub column: usize,
    pub kind: LengthKind,
    /// Identity of the virtual output field appended to the scan schema.
    pub id: ColumnId,
}

impl LengthProjection {
    /// Checks that the source column type can produce this length projection.
    pub fn validate_source(&self, source: &Field) -> Result<(), IrError> {
        if self.kind.supports_type(&source.data_type) {
            Ok(())
        } else {
            Err(IrError::invalid_plan(format!(
                "Length projection {:?} is incompatible with column '{}'",
                self.kind, source.name
            )))
        }
    }

    /// The virtual output field appended after the raw projection at `index`.
    pub fn output_field(&self, index: usize, source: &Field) -> Result<Field, IrError> {
        self.validate_source(source)?;
        Ok(Field::new(
            format!("__goose_len_{index}"),
            DataType::Int32,
            source.nullable,
        )
        .with_id(self.id))
    }
}

/// Pure IR table scan specification independent of any storage or I/O runtime.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct TableScanSpec {
    pub table_name: String,
    pub schema: Schema,
    pub projection: Option<Vec<usize>>,
    /// Virtual length columns appended after the projected raw columns.
    pub length_projections: Vec<LengthProjection>,
    pub filters: Vec<Expr>,
    /// At most one conjunctive membership per scan column slot.
    pub key_sets: Vec<ScanKeySet>,
    #[rkyv(with = rkyv::with::Map<crate::rkyv_ext::UsizeAsU64>)]
    pub limit: Option<usize>,
}

impl TableScanSpec {
    pub fn new(table_name: impl Into<String>, schema: Schema) -> Self {
        Self {
            table_name: table_name.into(),
            schema,
            projection: None,
            length_projections: Vec::new(),
            filters: Vec::new(),
            key_sets: Vec::new(),
            limit: None,
        }
    }

    pub fn projected_schema(&self) -> Schema {
        self.try_projected_schema()
            .unwrap_or_else(|_| Schema::new(Vec::new()))
    }

    fn try_raw_projected_schema(&self, projection: Option<&[usize]>) -> Result<Schema, IrError> {
        match projection {
            Some(indices) => self.schema.project(indices),
            None => Ok(self.schema.clone()),
        }
    }

    /// Output schema of a scan for `projection`: the raw fields followed by the virtual length
    /// outputs, without qualifiers added.
    pub fn try_scan_output_schema(&self, projection: Option<&[usize]>) -> Result<Schema, IrError> {
        let mut schema = self.try_raw_projected_schema(projection)?;
        schema.fields.extend(self.try_length_output_fields()?);
        Ok(schema)
    }

    pub fn try_projected_schema(&self) -> Result<Schema, IrError> {
        let mut schema = self.try_raw_projected_schema(self.projection.as_deref())?;
        for field in &mut schema.fields {
            if field.qualifier.is_none() {
                field.qualifier = Some(self.table_name.clone());
            }
        }
        schema.fields.extend(self.try_length_output_fields()?);
        Ok(schema)
    }

    /// Output fields of the virtual length projections, appended after the raw projection.
    pub fn try_length_output_fields(&self) -> Result<Vec<Field>, IrError> {
        self.length_projections
            .iter()
            .enumerate()
            .map(|(i, lp)| {
                let src = self
                    .schema
                    .fields
                    .get(lp.column)
                    .ok_or_else(|| IrError::invalid_plan("Invalid length projection column"))?;
                lp.output_field(i, src)
            })
            .collect()
    }
}

/// Expansion semantics for [`LogicalPlan::Unnest`].
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum UnnestMode {
    /// Positional array unnesting producing one output column per array expression (plus optional
    /// trailing `Int64` ordinality).
    #[default]
    Unnest,
    /// `FLATTEN(v[, path])` expansion producing `(key VARCHAR, index BIGINT, value VARIANT)`.
    Flatten,
}

/// A single CTE definition stored once in a plan-root [`LogicalPlan::WithCtes`] table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CteDef {
    /// An explicit MATERIALIZED definition retains one shared evaluation.
    pub materialized: bool,
    pub id: u64,
    pub plan: LogicalPlan,
}

static NEXT_CTE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Allocate a process-wide unique ordinary CTE identifier.
///
/// Independently bound DataFrame plans and optimizer-introduced [`LogicalPlan::WithCtes`]
/// blocks can coexist inside one query whose physical execution keys `CteResults` by
/// [`CteDef::id`], so all CTE producers share this single monotonic source.
pub fn next_cte_id() -> u64 {
    NEXT_CTE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// High-bit tag identifying optimizer-synthesized 3VL permission-guard CTEs (disjoint from
/// ordinary user CTEs `< PERMISSION_CTE_ID_BIT` and recursive CTEs `>= RECURSIVE_CTE_ID_BASE`).
pub const PERMISSION_CTE_ID_BIT: u64 = 1 << 60;

/// Tag a raw CTE identifier as an optimizer-synthesized 3VL permission-guard CTE.
#[inline]
pub const fn tag_permission_cte_id(id: u64) -> u64 {
    id | PERMISSION_CTE_ID_BIT
}

/// Returns `true` when `id` carries the optimizer-synthesized 3VL permission-guard provenance tag.
#[inline]
pub const fn is_permission_cte_id(id: u64) -> bool {
    (id & PERMISSION_CTE_ID_BIT) != 0 && id < crate::recursion::RECURSIVE_CTE_ID_BASE
}

/// Strip [`PERMISSION_CTE_ID_BIT`] when present to recover the underlying dense CTE index.
#[inline]
pub const fn strip_permission_cte_bit(id: u64) -> u64 {
    if is_permission_cte_id(id) {
        id & !PERMISSION_CTE_ID_BIT
    } else {
        id
    }
}

/// Returns the underlying ordinary CTE ID (`< PERMISSION_CTE_ID_BIT`), stripping
/// [`PERMISSION_CTE_ID_BIT`] when present and returning `None` for reserved high-bit
/// namespaces (recursive CTEs and dynamic/workspace views).
#[inline]
pub const fn ordinary_cte_id(id: u64) -> Option<u64> {
    let raw = strip_permission_cte_bit(id);
    if raw < PERMISSION_CTE_ID_BIT {
        Some(raw)
    } else {
        None
    }
}

/// Ensure subsequent [`next_cte_id`] calls return values strictly greater than `max_seen`
/// (ignoring identifiers in the permission-CTE and recursive-CTE namespaces).
pub fn advance_cte_id_past(max_seen: u64) {
    if max_seen < PERMISSION_CTE_ID_BIT {
        NEXT_CTE_ID.fetch_max(max_seen + 1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// One grouping set inside [`LogicalPlan::Aggregate::grouping_sets`].
///
/// `keys` selects the active (non-nulled) 0-based indices into `group_exprs`
/// and `id` is the stable `Int64` value emitted in the trailing synthetic
/// grouping-set-id column at output index `group_exprs.len()`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GroupingSet {
    pub id: i64,
    pub keys: Vec<usize>,
}

#[derive(Debug, Eq)]
pub enum LogicalPlan {
    Unnest {
        /// Expansion mode (`Unnest` vs `Flatten`).
        mode: UnnestMode,
        /// LEFT UNNEST join condition, evaluated on each expanded row.
        outer_on: Option<Expr>,
        input: Box<Self>,
        exprs: Vec<Expr>,
        /// Output fields appended to the input row.
        fields: Vec<Field>,
    },
    Window {
        input: Box<Self>,
        window_exprs: Vec<crate::WindowExpr>,
        partition_limit: Option<usize>,
        schema: Schema,
    },
    /// Plan-root CTE table storing each shared definition once in topological order.
    WithCtes {
        ctes: Vec<CteDef>,
        body: Box<LogicalPlan>,
    },
    /// Leaf reference to a CTE defined by an enclosing [`LogicalPlan::WithCtes`].
    CteRef {
        id: u64,
        schema: Schema,
    },
    TableScan(TableScanSpec),
    Filter {
        input: Box<LogicalPlan>,
        predicate: Expr,
    },
    Project {
        input: Box<LogicalPlan>,
        exprs: Vec<Expr>,
        schema: Schema,
    },
    Aggregate {
        default_groups: Vec<Vec<ScalarValue>>,
        input: Box<LogicalPlan>,
        group_exprs: Vec<Expr>,
        /// Empty for ordinary `GROUP BY`. When non-empty, each grouping set picks a
        /// subset of `group_exprs` (nulling the rest) and appends a non-null `Int64`
        /// grouping-set-id column at schema index `group_exprs.len()`.
        grouping_sets: Vec<GroupingSet>,
        aggr_exprs: Vec<Expr>,
        schema: Schema,
    },
    Join {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        kind: JoinKind,
        condition: Option<Expr>,
        schema: Schema,
    },
    Sort {
        input: Box<LogicalPlan>,
        exprs: Vec<SortExpr>,
    },
    Limit {
        input: Box<LogicalPlan>,
        skip: usize,
        fetch: Option<usize>,
    },
    Union {
        inputs: Vec<LogicalPlan>,
        schema: Schema,
    },
    Values {
        schema: Schema,
        rows: Vec<Vec<ScalarValue>>,
    },
}

// Rewrites copy and compare entire subtrees. Grow the stack at each recursive
// edge and keep equality and hashing in the same field order as the plan.
macro_rules! impl_plan_traits {
    ($($variant:ident { $($field:ident),+ }),*) => {
        crate::expr::impl_node_clone! {
            LogicalPlan; TableScan; $($variant { $($field),+ }),*
        }

        impl PartialEq for LogicalPlan {
            #[stacksafe::stacksafe]
            fn eq(&self, other: &Self) -> bool {
                match self {
                    Self::TableScan(a) => matches!(other, Self::TableScan(b) if a == b),
                    $(Self::$variant { $($field),+ } => {
                        let left = ($($field,)+);
                        matches!(other, Self::$variant { $($field),+ } if left == ($($field,)+))
                    },)*
                }
            }
        }

        impl Hash for LogicalPlan {
            #[stacksafe::stacksafe]
            fn hash<H: Hasher>(&self, state: &mut H) {
                std::mem::discriminant(self).hash(state);
                match self {
                    Self::TableScan(scan) => scan.hash(state),
                    $(Self::$variant { $($field),+ } => { $($field.hash(state);)+ },)*
                }
            }
        }
    };
}

impl_plan_traits! {
    Unnest { mode, outer_on, input, exprs, fields },
    Window { input, window_exprs, partition_limit, schema },
    WithCtes { ctes, body },
    CteRef { id, schema },
    Filter { input, predicate },
    Project { input, exprs, schema },
    Aggregate { default_groups, input, group_exprs, grouping_sets, aggr_exprs, schema },
    Join { left, right, kind, condition, schema },
    Sort { input, exprs },
    Limit { input, skip, fetch },
    Union { inputs, schema },
    Values { schema, rows }
}

impl Default for LogicalPlan {
    fn default() -> Self {
        Self::empty(Schema::empty())
    }
}

impl LogicalPlan {
    /// Constructs a zero-row relation with the given schema (`Values { rows: [], schema }`).
    pub fn empty(schema: Schema) -> Self {
        Self::Values {
            schema,
            rows: Vec::new(),
        }
    }

    /// Constructs a single zero-column row (`Values { rows: [[]], schema: [] }`), e.g. for
    /// `SELECT` queries without a `FROM` clause.
    pub fn one_row() -> Self {
        Self::Values {
            schema: Schema::empty(),
            rows: vec![Vec::new()],
        }
    }

    /// Returns true when this node is a statically zero-row `Values` relation.
    pub fn is_empty_values(&self) -> bool {
        matches!(self, Self::Values { rows, .. } if rows.is_empty())
    }

    /// Constructs a duplicate-eliminating plan over `input`.
    ///
    /// Non-empty schemas desugar to an identity-grouping `Aggregate` with no aggregate
    /// expressions. Zero-column schemas desugar to `Limit { skip: 0, fetch: Some(1) }` so
    /// an empty zero-column input still yields zero rows rather than a global aggregate's single
    /// row.
    pub fn distinct(input: Self) -> Self {
        let schema = input.schema();
        if schema.is_empty() {
            return Self::Limit {
                input: Box::new(input),
                skip: 0,
                fetch: Some(1),
            };
        }
        let group_exprs = schema
            .fields
            .iter()
            .map(|f| {
                crate::col_with_id(
                    f.column_id(),
                    f.qualifier.clone(),
                    f.name.clone(),
                    f.data_type.clone(),
                )
            })
            .collect();
        Self::Aggregate {
            input: Box::new(input),
            group_exprs,
            grouping_sets: Vec::new(),
            aggr_exprs: Vec::new(),
            default_groups: Vec::new(),
            schema,
        }
    }

    /// Returns `input` when this node is a pure identity-grouping `Aggregate` (`DISTINCT` over
    /// every input column in order with no aggregate expressions, grouping sets, or default
    /// groups).
    pub fn as_distinct_input(&self) -> Option<&Self> {
        let Self::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        } = self
        else {
            return None;
        };
        if !aggr_exprs.is_empty()
            || !grouping_sets.is_empty()
            || !default_groups.is_empty()
            || group_exprs.is_empty()
        {
            return None;
        }
        let input_schema = input.schema_ref();
        if group_exprs.len() != input_schema.len() || schema.len() != input_schema.len() {
            return None;
        }
        let identity = group_exprs
            .iter()
            .zip(&schema.fields)
            .zip(&input_schema.fields)
            .enumerate()
            .all(|(i, ((expr, out_f), in_f))| {
                matches!(
                    expr,
                    Expr::Column { id, name, qualifier, .. }
                        if input_schema.resolve_column(*id, qualifier.as_deref(), name) == Some(i)
                ) && out_f == in_f
                    && out_f.qualifier == in_f.qualifier
            });
        identity.then_some(input.as_ref())
    }

    /// Returns true when this node is an identity-grouping `Aggregate` equivalent to `DISTINCT`.
    pub fn is_distinct_aggregate(&self) -> bool {
        self.as_distinct_input().is_some()
    }

    /// Replaces `self` with an empty placeholder relation and returns the previous value.
    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}

// Borrowed inspection, owned rewrites and iterative destruction must agree on
// the order of children and expression roots, including CTE definitions and ASOF times.
macro_rules! logical_inputs {
    ($children:ident, $expressions:ident, $iter:ident, $window:ident $(, $mutable:ident)?) => {
        pub fn $children<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Self) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::WithCtes { ctes, body } => {
                    for cte in ctes { visit(&$($mutable)? cte.plan)?; }
                    visit(body)
                }
                Self::Join { left, right, .. } => {
                    visit(left)?;
                    visit(right)
                }
                Self::Union { inputs, .. } => inputs.$iter().try_for_each(visit),
                Self::Filter { input, .. }
                | Self::Unnest { input, .. } | Self::Window { input, .. }
                | Self::Project { input, .. } | Self::Aggregate { input, .. }
                | Self::Sort { input, .. } | Self::Limit { input, .. } => visit(input),
                Self::TableScan(_) | Self::CteRef { .. } | Self::Values { .. } => Ok(()),
            }
        }

        pub(crate) fn $expressions<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Expr) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::Unnest { exprs, outer_on, .. } => exprs.$iter().chain(outer_on).try_for_each(visit),
                Self::Window { window_exprs, .. } => window_exprs.$iter().flat_map(|w| w.$window()).try_for_each(visit),
                Self::TableScan(spec) => spec.filters.$iter().try_for_each(visit),
                Self::Filter { predicate, .. } => visit(predicate),
                Self::Project { exprs, .. } => exprs.$iter().try_for_each(visit),
                Self::Aggregate { group_exprs, aggr_exprs, .. } => group_exprs.$iter().chain(aggr_exprs).try_for_each(visit),
                Self::Join { kind, condition, .. } => {
                    match kind {
                        JoinKind::Regular(_) => {}
                        JoinKind::Asof(asof) => {
                            visit(&$($mutable)? asof.left_time)?;
                            visit(&$($mutable)? asof.right_time)?;
                        }
                        JoinKind::MarkIn(mark_in) => {
                            visit(&$($mutable)? mark_in.left_expr)?;
                            visit(&$($mutable)? mark_in.right_expr)?;
                        }
                    }
                    condition.$iter().try_for_each(visit)
                }
                Self::Sort { exprs, .. } =>
                    exprs.$iter().try_for_each(|key| visit(&$($mutable)? key.expr)),
                Self::WithCtes { .. } | Self::CteRef { .. } | Self::Limit { .. }
                | Self::Union { .. } | Self::Values { .. } => Ok(()),
            }
        }
    };
}

pub(crate) fn push_plan_drop_children(
    node: &mut LogicalPlan,
    stack: &mut crate::expr::DropWorklist,
) {
    let Ok(()) = node.try_for_each_child_mut(|child| {
        stack.push_plan(child.take());
        Ok::<_, std::convert::Infallible>(())
    });
    let Ok(()) = node.try_for_each_expression_mut(|expr| {
        stack.push_expr(expr.take());
        Ok::<_, std::convert::Infallible>(())
    });
}

impl LogicalPlan {
    pub(crate) fn is_leaf_for_drop(&self) -> bool {
        matches!(self, Self::Values { .. } | Self::CteRef { .. })
            || matches!(self, Self::TableScan(spec) if spec.filters.is_empty())
    }
}
impl Drop for LogicalPlan {
    fn drop(&mut self) {
        if self.is_leaf_for_drop() {
            return;
        }
        let mut stack = crate::expr::DropWorklist::default();
        push_plan_drop_children(self, &mut stack);
        stack.drain();
    }
}

/// Number of key output columns emitted by a [`LogicalPlan::Aggregate`]
/// (`group_exprs.len()` for ordinary `GROUP BY`, or `group_exprs.len() + 1`
/// including the trailing `Int64` grouping-set-id column when `grouping_sets` is non-empty).
pub fn agg_key_count(group_exprs_len: usize, grouping_sets: &[GroupingSet]) -> usize {
    group_exprs_len + usize::from(!grouping_sets.is_empty())
}

fn validate_grouping_sets(
    grouping_sets: &[GroupingSet],
    group_exprs: &[Expr],
    output: &Schema,
) -> Result<(), IrError> {
    if grouping_sets.is_empty() {
        return Ok(());
    }
    if output.len() < group_exprs.len() + 1 {
        return Err(IrError::invalid_plan(
            "Aggregate with grouping sets is missing the grouping-set-id output field",
        ));
    }
    let id_field = output.field(group_exprs.len());
    if id_field.data_type != DataType::Int64 || id_field.nullable {
        return Err(IrError::invalid_plan(
            "Aggregate grouping-set-id field must be non-null Int64",
        ));
    }
    let mut seen_ids = HashSet::with_capacity(grouping_sets.len());
    for set in grouping_sets {
        if !seen_ids.insert(set.id) {
            return Err(IrError::invalid_plan("Duplicate grouping set id"));
        }
        let mut seen_keys = HashSet::with_capacity(set.keys.len());
        for &key in &set.keys {
            if key >= group_exprs.len() || !seen_keys.insert(key) {
                return Err(IrError::invalid_plan(
                    "Invalid or duplicate key index in grouping set",
                ));
            }
        }
    }
    for (idx, field) in output.fields.iter().take(group_exprs.len()).enumerate() {
        if grouping_sets.iter().any(|s| !s.keys.contains(&idx)) && !field.nullable {
            return Err(IrError::invalid_plan(
                "Rolled-up grouping key output field must be nullable",
            ));
        }
    }
    Ok(())
}

/// Check typed keys before synthesizing empty grouping-set results on a logical aggregate
/// (supporting both ordinary `GROUP BY` and extended `grouping_sets`).
pub fn validate_default_groups_with_sets(
    defaults: &[Vec<ScalarValue>],
    keys: &[Expr],
    grouping_sets: &[GroupingSet],
    input: &Schema,
    output: &Schema,
) -> Result<(), IrError> {
    validate_grouping_sets(grouping_sets, keys, output)?;
    if grouping_sets.is_empty() {
        return validate_default_groups(defaults, keys, input, output);
    }
    let types = keys
        .iter()
        .map(|k| k.data_type(input))
        .collect::<Result<Vec<_>, _>>()?;
    let key_count = keys.len() + 1;
    if output.len() < key_count
        || !output
            .fields
            .iter()
            .zip(&types)
            .all(|(field, dt)| field.data_type == *dt)
    {
        return Err(IrError::invalid_plan(
            "Grouping set key type differs from aggregate output schema",
        ));
    }
    validate_default_rows(defaults, key_count, output)
}

/// Check typed keys before synthesizing empty grouping-set results.
pub fn validate_default_groups(
    defaults: &[Vec<ScalarValue>],
    keys: &[Expr],
    input: &Schema,
    output: &Schema,
) -> Result<(), IrError> {
    if defaults.is_empty() {
        return Ok(());
    }
    let types = keys
        .iter()
        .map(|k| k.data_type(input))
        .collect::<Result<Vec<_>, _>>()?;
    if output.len() < keys.len()
        || !output
            .fields
            .iter()
            .zip(&types)
            .all(|(field, dt)| field.data_type == *dt)
    {
        return Err(IrError::invalid_plan(
            "Default grouping key differs from aggregate output schema",
        ));
    }
    validate_default_rows(defaults, keys.len(), output)
}

fn validate_default_rows(
    defaults: &[Vec<ScalarValue>],
    key_count: usize,
    output: &Schema,
) -> Result<(), IrError> {
    let mut seen = HashSet::new();
    for row in defaults {
        if key_count == 0
            || row.len() != key_count
            || !row.iter().zip(&output.fields).all(|(value, field)| {
                value.data_type() == field.data_type && (!value.is_null() || field.nullable)
            })
        {
            return Err(IrError::invalid_plan(
                "Invalid default grouping key width or type",
            ));
        }
        if !seen.insert(row) {
            return Err(IrError::invalid_plan("Duplicate default grouping key"));
        }
    }
    Ok(())
}

/// Infer each expanded field across every alternative, including rolled-up NULLs.
pub fn expand_schema(
    input: &Schema,
    projections: &[Vec<Expr>],
    names: &[String],
) -> Result<Schema, IrError> {
    let first = projections
        .first()
        .ok_or_else(|| IrError::invalid_plan("Expand needs at least one projection"))?;
    if projections.iter().any(|p| p.len() != names.len()) {
        return Err(IrError::invalid_plan("Expand projection widths differ"));
    }
    let mut fields = first
        .iter()
        .zip(names)
        .map(|(e, name)| Ok(Field::new(name, e.data_type(input)?, e.nullable(input))))
        .collect::<Result<Vec<_>, IrError>>()?;
    for set in &projections[1..] {
        for (expr, field) in set.iter().zip(&mut fields) {
            if expr.data_type(input)? != field.data_type {
                return Err(IrError::type_mismatch(format!(
                    "Expand type mismatch for {}",
                    field.name
                )));
            }
            field.nullable |= expr.nullable(input);
        }
    }
    Ok(Schema::new(fields))
}

pub const DEFAULT_UNNEST_FANOUT: f64 = 4.0;

/// Validate the append-only schema and array types used by positional UNNEST.
pub fn validate_unnest_fields(
    input: &Schema,
    exprs: &[Expr],
    fields: &[Field],
) -> Result<(), IrError> {
    validate_unnest(input, exprs, fields, None, UnnestMode::Unnest)
}

pub fn validate_unnest(
    input: &Schema,
    exprs: &[Expr],
    fields: &[Field],
    outer_on: Option<&Expr>,
    mode: UnnestMode,
) -> Result<(), IrError> {
    if let Some(on) = outer_on {
        let mut output = input.clone();
        output.fields.extend_from_slice(fields);
        if !matches!(on.data_type(&output)?, DataType::Boolean | DataType::Null) {
            return Err(IrError::type_mismatch(
                "UNNEST join condition requires BOOLEAN",
            ));
        }
    }
    let mut keys = input
        .fields
        .iter()
        .map(Field::column_id)
        .filter(|id| id.is_bound())
        .collect::<HashSet<_>>();
    if mode == UnnestMode::Flatten {
        if exprs.len() != 1
            || fields.len() != 3
            || fields[0].data_type != DataType::Utf8
            || fields[1].data_type != DataType::Int64
            || fields[2].data_type != DataType::Variant
        {
            return Err(IrError::invalid_plan(
                "FLATTEN requires one input expression and (VARCHAR, BIGINT, VARIANT) outputs",
            ));
        }
        if !matches!(
            exprs[0].data_type(input)?,
            DataType::Variant | DataType::Null
        ) {
            return Err(IrError::type_mismatch("FLATTEN expects a VARIANT input"));
        }
        for field in fields {
            let id = field.column_id();
            if !field.nullable || (id.is_bound() && !keys.insert(id)) {
                return Err(IrError::invalid_plan(
                    "Invalid or duplicate FLATTEN output field",
                ));
            }
        }
        return Ok(());
    }
    if exprs.is_empty() || !(exprs.len()..=exprs.len() + 1).contains(&fields.len()) {
        return Err(IrError::invalid_plan(
            "UNNEST requires one output per array expression",
        ));
    }
    for (expr, field) in exprs.iter().zip(fields) {
        if !matches!(expr.data_type(input)?, DataType::Variant | DataType::Null) {
            return Err(IrError::type_mismatch("UNNEST expects a VARIANT array"));
        }
        let id = field.column_id();
        if field.data_type != DataType::Variant
            || !field.nullable
            || (id.is_bound() && !keys.insert(id))
        {
            return Err(IrError::invalid_plan(
                "Invalid or duplicate UNNEST output field",
            ));
        }
    }
    if let Some(ordinal) = fields.get(exprs.len())
        && (ordinal.data_type != DataType::Int64
            || ordinal.nullable != outer_on.is_some()
            || (ordinal.column_id().is_bound() && !keys.insert(ordinal.column_id())))
    {
        return Err(IrError::invalid_plan(
            "Invalid or duplicate UNNEST ordinality field",
        ));
    }
    Ok(())
}

pub fn validate_expand_schema(
    input: &Schema,
    projections: &[Vec<Expr>],
    schema: &Schema,
) -> Result<(), IrError> {
    let names = schema
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect::<Vec<_>>();
    let inferred = expand_schema(input, projections, &names)?;
    if !inferred
        .fields
        .iter()
        .zip(&schema.fields)
        .all(|(i, f)| i.data_type == f.data_type && (!i.nullable || f.nullable))
    {
        return Err(IrError::invalid_plan(
            "Expand output type or nullability differs from projections",
        ));
    }
    Ok(())
}

impl LogicalPlan {
    /// Base tables referenced by this plan, including scans in expression subqueries.
    pub fn referenced_tables(&self) -> Vec<String> {
        #[stacksafe::stacksafe]
        fn collect(plan: &LogicalPlan, names: &mut BTreeSet<String>) {
            if let LogicalPlan::TableScan(spec) = plan {
                names.insert(spec.table_name.clone());
            }
            plan.visit_direct_subqueries(&mut |subquery| collect(subquery, names));
            for child in plan.children() {
                collect(child, names);
            }
        }
        let mut names = BTreeSet::new();
        collect(self, &mut names);
        names.into_iter().collect()
    }

    /// Walk relational inputs in definition order. A CTE reference is a leaf,
    /// so a shared definition is visited once and independent scopes stay distinct.
    #[stacksafe::stacksafe]
    pub fn try_visit<'a, E>(
        &'a self,
        visit: &mut impl FnMut(&'a Self) -> Result<(), E>,
    ) -> Result<(), E> {
        visit(self)?;
        self.try_for_each_child(|input| input.try_visit(visit))
    }

    /// Visit expressions in this relational tree without entering nested expression subqueries.
    #[stacksafe::stacksafe]
    pub fn any_expr(&self, test: &mut impl FnMut(&Expr) -> bool) -> bool {
        self.any_direct_expr(test)
            || self
                .try_for_each_child(|p| if p.any_expr(test) { Err(()) } else { Ok(()) })
                .is_err()
    }

    /// Tests expression nodes attached to this operator without visiting child plans.
    pub fn any_direct_expr(&self, test: &mut impl FnMut(&Expr) -> bool) -> bool {
        self.try_for_each_expression(|expr| if expr.any_expr(test) { Err(()) } else { Ok(()) })
            .is_err()
    }

    /// Visits every nested subquery plan directly attached to this operator's expressions
    /// without recursing into relational child plans.
    pub fn visit_direct_subqueries(&self, visit: &mut impl FnMut(&Self)) {
        self.any_direct_expr(&mut |expr| {
            if let Some(sub) = expr.subquery_plan() {
                visit(sub);
            }
            false
        });
    }

    /// Walks the reachable relational tree including nested expression subqueries and
    /// referenced CTE definitions (in reverse dependency order so unused CTEs are skipped).
    #[stacksafe::stacksafe]
    pub fn visit_reachable(
        &self,
        uses: &mut std::collections::HashMap<u64, usize>,
        visit: &mut impl FnMut(&Self),
    ) {
        visit(self);
        match self {
            Self::CteRef { id, .. } => {
                *uses.entry(*id).or_default() += 1;
            }
            Self::WithCtes { ctes, body } => {
                body.visit_reachable(uses, visit);
                for cte in ctes.iter().rev() {
                    if uses.get(&cte.id).copied().unwrap_or(0) > 0 {
                        cte.plan.visit_reachable(uses, visit);
                    }
                }
            }
            _ => {
                self.visit_direct_subqueries(&mut |sub| sub.visit_reachable(uses, visit));
                for child in self.children() {
                    child.visit_reachable(uses, visit);
                }
            }
        }
    }

    /// Collects the names of all table scans reachable from this plan (skipping unused CTEs).
    pub fn reachable_table_names(&self) -> BTreeSet<String> {
        let mut tables = BTreeSet::new();
        self.visit_reachable(&mut std::collections::HashMap::new(), &mut |node| {
            if let Self::TableScan(scan) = node {
                tables.insert(scan.table_name.clone());
            }
        });
        tables
    }

    /// Collect references to a given enclosing query, respecting nested lexical scopes.
    #[stacksafe::stacksafe]
    pub fn outer_references(&self, depth: usize, out: &mut HashSet<String>) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn { name, depth: d, .. } if *d == depth => {
                    out.insert(name.clone());
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => p.outer_references(depth + 1, out),
                _ => {}
            }
            false
        });
    }

    /// Collect authoritative bound [`ColumnId`] references to a given enclosing query,
    /// resolving unbound outer references against `schema`.
    #[stacksafe::stacksafe]
    pub fn outer_reference_ids_in(
        &self,
        depth: usize,
        schema: &Schema,
        out: &mut HashSet<ColumnId>,
    ) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn {
                    id,
                    qualifier,
                    name,
                    depth: d,
                    ..
                } if *d == depth => {
                    let resolved = schema
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .map_or(*id, |idx| schema.field(idx).column_id());
                    if resolved.is_bound() {
                        out.insert(resolved);
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => {
                    p.outer_reference_ids_in(depth + 1, schema, out)
                }
                _ => {}
            }
            false
        });
    }

    /// Collect authoritative bound [`ColumnId`] references to a given enclosing query,
    /// respecting nested lexical scopes.
    #[stacksafe::stacksafe]
    pub(crate) fn outer_reference_ids(&self, depth: usize, out: &mut HashSet<ColumnId>) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn { id, depth: d, .. } if *d == depth => {
                    if id.is_bound() {
                        out.insert(*id);
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => p.outer_reference_ids(depth + 1, out),
                _ => {}
            }
            false
        });
    }

    #[stacksafe::stacksafe]
    pub fn schema_ref(&self) -> Cow<'_, Schema> {
        match self {
            LogicalPlan::WithCtes { body, .. } => body.schema_ref(),
            LogicalPlan::CteRef { schema, .. } => Cow::Borrowed(schema),
            LogicalPlan::TableScan(spec) => {
                if spec.projection.is_none()
                    && spec.schema.fields.iter().all(|f| f.qualifier.is_some())
                {
                    Cow::Borrowed(&spec.schema)
                } else {
                    Cow::Owned(spec.projected_schema())
                }
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => input.schema_ref(),
            LogicalPlan::Unnest { input, fields, .. } => {
                let mut schema = input.schema();
                schema.fields.extend(fields.iter().cloned());
                Cow::Owned(schema)
            }
            LogicalPlan::Window { schema, .. }
            | LogicalPlan::Project { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Join { schema, .. }
            | LogicalPlan::Union { schema, .. }
            | LogicalPlan::Values { schema, .. } => Cow::Borrowed(schema),
        }
    }

    pub fn schema(&self) -> Schema {
        self.schema_ref().into_owned()
    }

    logical_inputs!(
        try_for_each_child,
        try_for_each_expression,
        iter,
        expressions
    );
    logical_inputs!(
        try_for_each_child_mut,
        try_for_each_expression_mut,
        iter_mut,
        expressions_mut,
        mut
    );

    pub fn children(&self) -> Vec<&LogicalPlan> {
        let mut children = Vec::new();
        let Ok(()) = self.try_for_each_child(|input| {
            children.push(input);
            Ok::<_, std::convert::Infallible>(())
        });
        children
    }

    /// Rebuild just this node; replacement children may contain large subtrees.
    pub fn with_new_children(
        &self,
        mut children: Vec<LogicalPlan>,
    ) -> Result<LogicalPlan, IrError> {
        fn one(
            mut children: Vec<LogicalPlan>,
            message: &'static str,
        ) -> Result<Box<LogicalPlan>, IrError> {
            if children.len() != 1 {
                return Err(IrError::invalid_plan(message));
            }
            Ok(Box::new(children.pop().unwrap()))
        }
        // Clone operator metadata only. Cloning the input and then overwriting its
        // children would make canonicalization quadratic in the depth of a join tree.
        macro_rules! unary {
            ($kind:ident, $message:literal $(, $field:ident)*) => {
                Self::$kind { input: one(children, $message)?, $($field: $field.to_owned(),)* }
            }
        }
        macro_rules! binary {
            ($kind:ident $(, $field:ident)*) => {{
                let [left, right] = <[_; 2]>::try_from(children)
                    .map_err(|_| IrError::invalid_plan(concat!(stringify!($kind), " takes 2 children")))?;
                Self::$kind { left: Box::new(left), right: Box::new(right), $($field: $field.to_owned(),)* }
            }}
        }
        Ok(match self {
            Self::TableScan(_) | Self::CteRef { .. } | Self::Values { .. } => {
                if !children.is_empty() {
                    return Err(IrError::invalid_plan("Leaf node takes 0 children"));
                }
                self.clone()
            }
            Self::Filter { predicate, .. } => unary!(Filter, "Filter takes 1 child", predicate),
            Self::Project { exprs, schema, .. } => {
                unary!(Project, "Project takes 1 child", exprs, schema)
            }
            Self::Aggregate {
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema,
                ..
            } => unary!(
                Aggregate,
                "Aggregate takes 1 child",
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema
            ),
            Self::Join {
                kind,
                condition,
                schema,
                ..
            } => binary!(Join, kind, condition, schema),
            Self::Sort { exprs, .. } => unary!(Sort, "Sort takes 1 child", exprs),
            Self::Limit { skip, fetch, .. } => unary!(Limit, "Limit takes 1 child", skip, fetch),
            Self::Union { schema, .. } => Self::Union {
                inputs: children,
                schema: schema.clone(),
            },
            Self::Window {
                window_exprs,
                partition_limit,
                schema,
                ..
            } => unary!(
                Window,
                "Window takes one child",
                window_exprs,
                partition_limit,
                schema
            ),
            Self::Unnest {
                mode,
                exprs,
                fields,
                outer_on,
                ..
            } => {
                let input = one(children, "Unnest requires one input")?;
                validate_unnest(&input.schema(), exprs, fields, outer_on.as_ref(), *mode)?;
                Self::Unnest {
                    mode: *mode,
                    input,
                    exprs: exprs.clone(),
                    fields: fields.clone(),
                    outer_on: outer_on.clone(),
                }
            }
            Self::WithCtes { ctes, .. } => {
                if children.len() != ctes.len() + 1 {
                    return Err(IrError::invalid_plan(
                        "WithCtes requires one child per CTE plus body",
                    ));
                }
                let body = Box::new(children.pop().unwrap());
                Self::WithCtes {
                    body,
                    ctes: ctes
                        .iter()
                        .zip(children)
                        .map(|(def, plan)| CteDef {
                            materialized: def.materialized,
                            id: def.id,
                            plan,
                        })
                        .collect(),
                }
            }
        })
    }
}
