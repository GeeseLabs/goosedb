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

//! Physical operators and their ordered child traversal.

mod display;
mod verify;

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

pub use display::ScanPruning;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_vector::TableSource;
pub use verify::VerifyError;
pub use verify::VerifyErrorKind;

use crate::operators::hash_agg::HashAggMode;
use crate::planner::BuildSide;
use crate::planner::GroupingPlan;

/// Extend an explicit scan projection with any columns referenced by pushed filters.
pub(crate) fn extend_projection_with_filters(spec: &TableScanSpec) -> Option<Vec<usize>> {
    if spec.has_scan_fields() || !spec.filter_scan_fields.is_empty() {
        let mut projection: Vec<usize> = spec
            .scan_fields
            .iter()
            .chain(&spec.filter_scan_fields)
            .map(|sf| sf.col)
            .collect();
        if !spec.has_scan_fields()
            && let Some(proj) = &spec.projection
        {
            projection.extend(proj.iter().copied());
        }
        let mut names = HashSet::new();
        for predicate in &spec.filters {
            predicate.referenced_columns(&mut names);
        }
        projection.extend(names.iter().filter_map(|name| spec.schema.index_of(name)));
        projection.sort_unstable();
        projection.dedup();
        return Some(projection);
    }
    let mut projection = spec.projection.clone()?;
    let mut names = HashSet::new();
    for predicate in &spec.filters {
        predicate.referenced_columns(&mut names);
    }
    projection.extend(names.iter().filter_map(|name| spec.schema.index_of(name)));
    projection.sort_unstable();
    projection.dedup();
    Some(projection)
}

/// A single physical CTE definition stored once in [`PhysicalPlan::WithCtes`].
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(
    serialize_bounds(
        __S: rkyv::ser::Writer + rkyv::ser::Allocator + rkyv::ser::Sharing,
        __S::Error: rkyv::rancor::Source,
    ),
    deserialize_bounds(
        __D: rkyv::de::Pooling,
        __D::Error: rkyv::rancor::Source,
    ),
    bytecheck(bounds(
        __C: rkyv::validation::ArchiveContext + rkyv::validation::SharedContext,
        __C::Error: rkyv::rancor::Source,
    ))
)]
pub struct PhysicalCteDef {
    pub id: u64,
    #[rkyv(omit_bounds)]
    pub plan: PhysicalPlan,
}

/// A physical operator and its inputs. Workers receive these trees in archived stage plans.
/// Keep existing variants in declaration order to preserve their rkyv tags.
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(
    serialize_bounds(
        __S: rkyv::ser::Writer + rkyv::ser::Allocator + rkyv::ser::Sharing,
        __S::Error: rkyv::rancor::Source,
    ),
    deserialize_bounds(
        __D: rkyv::de::Pooling,
        __D::Error: rkyv::rancor::Source,
    ),
    bytecheck(bounds(
        __C: rkyv::validation::ArchiveContext + rkyv::validation::SharedContext,
        __C::Error: rkyv::rancor::Source,
    ))
)]
pub enum PhysicalPlan {
    Unnest {
        mode: goose_ir::UnnestMode,
        /// LEFT UNNEST join condition, evaluated on each expanded row.
        outer_on: Option<Expr>,
        #[rkyv(omit_bounds)]
        input: Box<Self>,
        exprs: Vec<Expr>,
        fields: Vec<goose_ir::Field>,
    },
    Expand {
        #[rkyv(omit_bounds)]
        input: Box<Self>,
        projections: Vec<Vec<Expr>>,
        schema: Schema,
    },
    Window {
        #[rkyv(omit_bounds)]
        input: Box<Self>,
        window_exprs: Vec<goose_ir::WindowExpr>,
        #[rkyv(with = rkyv::with::Map<goose_ir::rkyv_ext::UsizeAsU64>)]
        partition_limit: Option<usize>,
        partial: bool,
        schema: Schema,
    },

    WithCtes {
        #[rkyv(omit_bounds)]
        ctes: Vec<PhysicalCteDef>,
        #[rkyv(omit_bounds)]
        body: Box<PhysicalPlan>,
    },
    CteRef {
        id: u64,
        schema: Schema,
        partitioning: Option<Partitioning>,
    },

    Scan {
        spec: TableScanSpec,
    },
    Values {
        schema: Schema,
        rows: Vec<Vec<ScalarValue>>,
    },
    EmptyRelation {
        produce_one_row: bool,
        schema: Schema,
    },

    Filter {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        predicate: Expr,
    },
    Project {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        exprs: Vec<Expr>,
        schema: Schema,
    },

    HashAgg {
        #[rkyv(with = rkyv::with::Skip)]
        grouping_plan: GroupingPlan,
        default_key_positions: Vec<usize>,
        default_groups: Vec<Vec<ScalarValue>>,

        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<Expr>,

        mode: HashAggMode,
        schema: Schema,
    },

    /// Join inputs, keys and residual filter. At pipeline construction,
    /// `sorted_join_plan` can supply an inequality sweep or a merge order
    /// when the inputs and runtime resources permit it.
    HashJoin {
        #[rkyv(with = rkyv::with::Skip)]
        build_side: BuildSide,
        #[rkyv(omit_bounds)]
        left: Box<PhysicalPlan>,
        #[rkyv(omit_bounds)]
        right: Box<PhysicalPlan>,

        join_type: JoinType,
        on: Vec<(Expr, Expr)>,
        /// Empty denotes ordinary equality for every key.
        null_equals_null: Vec<bool>,
        filter: Option<Expr>,

        schema: Schema,
        output_projection: Option<(Vec<usize>, Vec<usize>)>,
    },
    AsofJoin {
        #[rkyv(omit_bounds)]
        left: Box<PhysicalPlan>,
        #[rkyv(omit_bounds)]
        right: Box<PhysicalPlan>,

        join_type: AsofJoinType,
        on: Vec<(Expr, Expr)>,
        left_time: Expr,
        right_time: Expr,
        match_op: AsofMatchOp,

        schema: Schema,
        output_projection: Option<(Vec<usize>, Vec<usize>)>,
    },

    Sort {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        exprs: Vec<SortExpr>,
    },
    TopN {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        exprs: Vec<SortExpr>,
        #[rkyv(with = goose_ir::rkyv_ext::UsizeAsU64)]
        fetch: usize,
    },
    Limit {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        #[rkyv(with = goose_ir::rkyv_ext::UsizeAsU64)]
        skip: usize,
        #[rkyv(with = rkyv::with::Map<goose_ir::rkyv_ext::UsizeAsU64>)]
        fetch: Option<usize>,
    },

    Distinct {
        partial: bool,
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
    },
    Union {
        #[rkyv(omit_bounds)]
        inputs: Vec<PhysicalPlan>,
        schema: Schema,
    },

    Exchange {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        partitioning: Partitioning,
    },
    /// Complete, locally planned input whose original row order is observable.
    /// Its exchange has one producer and one writer, regardless of the target layout.
    OrderedProducer {
        #[rkyv(omit_bounds)]
        input: Box<Self>,
    },
    /// Synthetic source representing pre-shuffled batches delivered to a distributed stage.
    ExchangeSource {
        has_filter_or_reduction: bool,
        estimated_base_rows: Option<u64>,

        exchange_id: u64,
        schema: Schema,
    },

    /// Streaming parallel table/file sink operator (Parquet / Hive-partitioned Parquet / Iceberg
    /// v3/v2).
    Sink {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        spec: SinkSpec,
    },

    /// Fixpoint of `base UNION [ALL] step`. In `step`, `CteRef { id }` reads the rows added by the
    /// previous iteration. Both branches are planned for one worker and reference no other CTE
    /// defined outside this node.
    RecursiveUnion {
        id: u64,
        #[rkyv(omit_bounds)]
        base: Box<PhysicalPlan>,
        #[rkyv(omit_bounds)]
        step: Box<PhysicalPlan>,
        distinct: bool,
        max_iterations: u64,
        schema: Schema,
    },
}

// Read and write traversal share the exhaustive classification and the same child order.
macro_rules! physical_inputs {
    ($unary:ident, $each:ident $(, $mutable:ident)?) => {
        pub fn $unary(&$($mutable)? self) -> Option<&$($mutable)? Self> {
            match self {
                Self::Filter { input, .. }
                | Self::Project { input, .. }
                | Self::HashAgg { input, .. }
                | Self::Unnest { input, .. }
                | Self::Expand { input, .. }
                | Self::Window { input, .. }
                | Self::Sort { input, .. }
                | Self::TopN { input, .. }
                | Self::Limit { input, .. }
                | Self::Distinct { input, .. }
                | Self::OrderedProducer { input }
                | Self::Exchange { input, .. }
                | Self::Sink { input, .. } => Some(input),
                Self::WithCtes { .. } | Self::HashJoin { .. } | Self::AsofJoin { .. }
                | Self::Union { .. } | Self::CteRef { .. }
                | Self::Scan { .. } | Self::ExchangeSource { .. } | Self::Values { .. }
                | Self::EmptyRelation { .. } | Self::RecursiveUnion { .. } => None,
            }
        }
        /// Direct inputs in execution order, including CTE definitions before their consumer.
        pub fn $each<'a>(&'a $($mutable)? self, mut visit: impl FnMut(&'a $($mutable)? Self)){
            match self {
                Self::WithCtes{ctes,body}=>{
                    for cte in ctes {visit(&$($mutable)? cte.plan);}
                    visit(body);
                }
                Self::HashJoin{left,right,..} | Self::AsofJoin{left,right,..}=>{visit(left);visit(right);}
                Self::Union{inputs,..}=>{for p in inputs {visit(p);}}
                Self::RecursiveUnion{base,step,..}=>{visit(base);visit(step);}
                p=>{if let Some(c)=p.$unary(){visit(c);}}
            }
        }
    };
}
impl PhysicalPlan {
    pub fn take(&mut self) -> Self {
        std::mem::replace(
            self,
            Self::EmptyRelation {
                schema: Schema::empty(),
                produce_one_row: false,
            },
        )
    }
    physical_inputs!(unary_input, for_each_child);
    physical_inputs!(unary_input_mut, for_each_child_mut, mut);

    /// Preorder traversal used for stable distributed scan IDs and statistics lineage.
    #[stacksafe::stacksafe]
    pub fn visit<'a>(&'a self, visit: &mut impl FnMut(&'a Self)) {
        visit(self);
        self.for_each_child(|child| child.visit(visit));
    }

    pub fn scan_count(&self) -> usize {
        let mut n = 0;
        self.visit(&mut |node| {
            if matches!(node, Self::Scan { .. }) {
                n += 1
            }
        });
        n
    }

    /// Freeze the input size before executing joins that can replay a build or probe.
    /// For a single source the final pruned range inventory is available when it opens.
    pub fn register_scan_progress(
        &self,
        budget: &goose_vector::ScanByteBudget,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) {
        budget.register_scan_inventory(|| {
            let mut scans = Vec::new();
            self.visit(&mut |node| {
                if let Self::Scan { spec } = node {
                    scans.push(spec);
                }
            });
            let bytes = if scans.len() > 1 {
                scans.iter().try_fold(0u64, |sum, spec| {
                    let source = catalog.get(&spec.table_name)?;
                    let projection = extend_projection_with_filters(spec);
                    sum.checked_add(
                        source.estimated_scan_input_bytes(projection.as_deref(), &spec.filters)?,
                    )
                })
            } else {
                None
            };
            Some((scans.len(), bytes))
        });
    }

    pub fn base_tables(&self) -> Vec<String> {
        let mut names = Vec::new();
        self.visit(&mut |node| {
            if let Self::Scan { spec } = node {
                names.push(spec.table_name.clone());
            }
        });
        names
    }

    /// True when this node is a bare unpartitioned, unordered `ROW_NUMBER()` window
    /// that can execute as a streaming step without buffering input.
    pub(crate) fn streams_row_numbers(&self) -> bool {
        matches!(
            self,
            Self::Window {
                window_exprs,
                partition_limit: None,
                ..
            } if matches!(
                window_exprs.as_slice(),
                [w] if w.func == goose_ir::WindowFunc::RowNumber
                    && w.partition_by.is_empty()
                    && w.order_by.is_empty()
                    && w.filter.is_none()
            )
        )
    }

    pub fn schema_ref(&self) -> Cow<'_, Schema> {
        let mut cur = self;
        loop {
            match cur {
                PhysicalPlan::WithCtes { body, .. } => cur = body,
                PhysicalPlan::CteRef { schema, .. } => return Cow::Borrowed(schema),
                PhysicalPlan::Unnest { input, fields, .. } => {
                    let mut schema = input.schema();
                    schema.fields.extend(fields.iter().cloned());
                    return Cow::Owned(schema);
                }
                PhysicalPlan::Scan { spec } => return Cow::Owned(spec.projected_schema()),
                PhysicalPlan::Values { schema, .. }
                | PhysicalPlan::EmptyRelation { schema, .. }
                | PhysicalPlan::Project { schema, .. }
                | PhysicalPlan::HashAgg { schema, .. }
                | PhysicalPlan::HashJoin { schema, .. }
                | PhysicalPlan::AsofJoin { schema, .. }
                | PhysicalPlan::Expand { schema, .. }
                | PhysicalPlan::Window { schema, .. }
                | PhysicalPlan::Union { schema, .. }
                | PhysicalPlan::RecursiveUnion { schema, .. }
                | PhysicalPlan::ExchangeSource { schema, .. } => return Cow::Borrowed(schema),
                PhysicalPlan::Filter { input, .. }
                | PhysicalPlan::Sort { input, .. }
                | PhysicalPlan::TopN { input, .. }
                | PhysicalPlan::Limit { input, .. }
                | PhysicalPlan::Distinct { input, .. }
                | PhysicalPlan::OrderedProducer { input }
                | PhysicalPlan::Exchange { input, .. } => cur = input,
                PhysicalPlan::Sink { .. } => return Cow::Owned(SinkSpec::output_schema()),
            }
        }
    }

    pub fn schema(&self) -> Schema {
        self.schema_ref().into_owned()
    }
}
