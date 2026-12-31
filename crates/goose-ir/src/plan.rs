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
mod sink_validation;
mod traverse;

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
pub use sink_validation::*;

use crate::expr::Expr;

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

/// Closed physical sub-stream projection for one column in a [`TableScanSpec`].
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
pub enum ColumnProjection {
    /// Full base column payload.
    #[default]
    Full,
    /// Byte length (`Int32`, `NULL -> NULL`) of a `Utf8` or `Binary` column.
    ByteLen,
    /// Unicode character length (`Int32`, `NULL -> NULL`) of a `Utf8` column (or byte length for
    /// `Binary`).
    CharLen,
    /// Non-null validity flag (`Boolean`, `nullable = false`, `true` iff non-null).
    IsValid,
}

impl ColumnProjection {
    /// Output [`DataType`] for projecting this sub-stream from a base column of type `base`, or
    /// `None` if this sub-stream is invalid for `base`.
    pub fn output_type(self, base: &DataType) -> Option<DataType> {
        match self {
            Self::Full => Some(base.clone()),
            Self::ByteLen | Self::CharLen => {
                matches!(base, DataType::Utf8 | DataType::Binary).then_some(DataType::Int32)
            }
            Self::IsValid => Some(DataType::Boolean),
        }
    }

    /// Output nullability for projecting this sub-stream from a base column with nullability
    /// `base_nullable`.
    #[inline]
    pub const fn output_nullable(self, base_nullable: bool) -> bool {
        match self {
            Self::Full | Self::ByteLen | Self::CharLen => base_nullable,
            Self::IsValid => false,
        }
    }

    /// Human-readable display suffix used in `EXPLAIN` projection lists.
    #[inline]
    pub const fn display_suffix(self) -> &'static str {
        match self {
            Self::Full => "",
            Self::ByteLen => "ByteLen",
            Self::CharLen => "CharLen",
            Self::IsValid => "IsValid",
        }
    }

    /// Builds the output [`Field`] for this sub-stream from `base`, binding it to `id`.
    pub fn field_for(self, base: &Field, table_name: &str, id: ColumnId) -> Result<Field, IrError> {
        let data_type = self.output_type(&base.data_type).ok_or_else(|| {
            IrError::type_mismatch(format!(
                "Invalid sub-column projection {:?} for column '{}' of type {}",
                self, base.name, base.data_type
            ))
        })?;
        let qualifier = base
            .qualifier
            .clone()
            .or_else(|| Some(table_name.to_owned()));
        match self {
            Self::Full => Ok(Field {
                id: if id.is_bound() { id } else { base.id },
                qualifier,
                name: base.name.clone(),
                data_type,
                nullable: base.nullable,
            }),
            Self::ByteLen | Self::CharLen | Self::IsValid => {
                if !id.is_bound() {
                    return Err(IrError::invalid_sql(format!(
                        "Derived sub-column projection {:?} on '{}' requires a bound ColumnId",
                        self, base.name
                    )));
                }
                Ok(Field {
                    id,
                    qualifier,
                    name: format!("{}:{}", base.name, self.display_suffix()),
                    data_type,
                    nullable: self.output_nullable(base.nullable),
                })
            }
        }
    }
}

/// One projected physical column or sub-stream slot emitted by a [`TableScanSpec`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ScanField {
    #[rkyv(with = crate::rkyv_ext::UsizeAsU64)]
    pub col: usize,
    pub projection: ColumnProjection,
    pub id: ColumnId,
}

/// Pure IR table scan specification independent of any storage or I/O runtime.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct TableScanSpec {
    pub table_name: String,
    pub schema: Schema,
    pub projection: Option<Vec<usize>>,
    /// Optional closed sub-column projection list. Empty when all outputs are base `Full`
    /// columns selected by [`Self::projection`]; when non-empty, defines the exact ordered output
    /// fields of this scan (and may include `ByteLen`, `CharLen`, or `IsValid` slots bound to
    /// fresh formal [`ColumnId`]s).
    pub scan_fields: Vec<ScanField>,
    /// Unprojected derived sub-column slots referenced solely by [`Self::filters`] after physical
    /// projection pruning on sources that natively evaluate sub-column filters.
    pub filter_scan_fields: Vec<ScanField>,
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
            scan_fields: Vec::new(),
            filter_scan_fields: Vec::new(),
            filters: Vec::new(),
            key_sets: Vec::new(),
            limit: None,
        }
    }

    #[inline]
    pub fn has_scan_fields(&self) -> bool {
        !self.scan_fields.is_empty()
    }

    #[inline]
    pub fn has_sub_columns(&self) -> bool {
        self.scan_fields
            .iter()
            .chain(&self.filter_scan_fields)
            .any(|sf| sf.projection != ColumnProjection::Full)
    }

    /// Returns the effective ordered [`ScanField`] list for this scan, expanding
    /// [`Self::projection`] into `Full` fields when [`Self::scan_fields`] is empty.
    pub fn effective_scan_fields(&self) -> Vec<ScanField> {
        if !self.scan_fields.is_empty() {
            return self.scan_fields.clone();
        }
        match &self.projection {
            Some(indices) => indices
                .iter()
                .filter_map(|&col| {
                    self.schema.fields.get(col).map(|f| ScanField {
                        col,
                        projection: ColumnProjection::Full,
                        id: f.id,
                    })
                })
                .collect(),
            None => self
                .schema
                .fields
                .iter()
                .enumerate()
                .map(|(col, f)| ScanField {
                    col,
                    projection: ColumnProjection::Full,
                    id: f.id,
                })
                .collect(),
        }
    }

    pub fn projected_schema(&self) -> Schema {
        self.try_projected_schema()
            .unwrap_or_else(|_| Schema::new(Vec::new()))
    }

    pub fn try_projected_schema(&self) -> Result<Schema, IrError> {
        if !self.scan_fields.is_empty() {
            let mut fields = Vec::with_capacity(self.scan_fields.len());
            let mut seen_derived_ids = HashSet::new();
            for sf in &self.scan_fields {
                let base = self.schema.fields.get(sf.col).ok_or_else(|| {
                    IrError::invalid_sql(format!(
                        "ScanField column index {} out of bounds for schema of len {}",
                        sf.col,
                        self.schema.len()
                    ))
                })?;
                if sf.projection != ColumnProjection::Full && !seen_derived_ids.insert(sf.id) {
                    return Err(IrError::invalid_sql(format!(
                        "Duplicate derived ScanField ColumnId {:?}",
                        sf.id
                    )));
                }
                fields.push(sf.projection.field_for(base, &self.table_name, sf.id)?);
            }
            return Ok(Schema::new(fields));
        }
        let mut schema = match &self.projection {
            Some(indices) => self.schema.project(indices)?,
            None => self.schema.clone(),
        };
        for field in &mut schema.fields {
            if field.qualifier.is_none() {
                field.qualifier = Some(self.table_name.clone());
            }
        }
        Ok(schema)
    }

    /// Schema against which [`Self::filters`] resolve: all base table columns (qualified with
    /// [`Self::table_name`]) plus any derived sub-column slots declared in [`Self::scan_fields`]
    /// or [`Self::filter_scan_fields`].
    pub fn filter_schema(&self) -> Result<Schema, IrError> {
        let mut fields = self.schema.fields.to_vec();
        for field in &mut fields {
            if field.qualifier.is_none() {
                field.qualifier = Some(self.table_name.clone());
            }
        }
        let mut seen_derived_ids = HashSet::new();
        for sf in self.scan_fields.iter().chain(&self.filter_scan_fields) {
            if sf.projection == ColumnProjection::Full {
                continue;
            }
            if !seen_derived_ids.insert(sf.id) {
                return Err(IrError::invalid_sql(format!(
                    "Duplicate derived ScanField ColumnId {:?}",
                    sf.id
                )));
            }
            let base = self.schema.fields.get(sf.col).ok_or_else(|| {
                IrError::invalid_sql(format!(
                    "ScanField column index {} out of bounds for schema of len {}",
                    sf.col,
                    self.schema.len()
                ))
            })?;
            fields.push(sf.projection.field_for(base, &self.table_name, sf.id)?);
        }
        Ok(Schema::new(fields))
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

// Partition each non-TableScan/non-WithCtes operator into its shallow metadata/schema
// fields and recursive relational child fields so physical memo interning and shallow
// hashing share one variant table with LogicalPlan.
macro_rules! for_each_plan_shallow_variant {
    ($mac:ident) => {
        $mac! {
            Unnest { shallow: [mode, outer_on, fields, exprs], children: [input] },
            Window { shallow: [partition_limit, schema, window_exprs], children: [input] },
            CteRef { shallow: [id, schema], children: [] },
            Filter { shallow: [predicate], children: [input] },
            Project { shallow: [schema, exprs], children: [input] },
            Aggregate { shallow: [grouping_sets, schema, default_groups, group_exprs, aggr_exprs], children: [input] },
            Join { shallow: [kind, schema, condition], children: [left, right] },
            Sort { shallow: [exprs], children: [input] },
            Limit { shallow: [skip, fetch], children: [input] },
            Union { shallow: [schema], children: [inputs] },
            Values { shallow: [schema, rows], children: [] }
        }
    };
}
pub(crate) use for_each_plan_shallow_variant;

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
