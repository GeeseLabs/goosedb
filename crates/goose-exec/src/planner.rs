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

//! Lower optimized logical plans to executable operator trees.
//!
//! `PhysicalPlanner` runs the same search for local and distributed queries.
//! `search` compares candidate costs, `properties` checks operator boundaries,
//! and `physical` defines the resulting tree. Output pruning and build-side
//! preparation run once on the selected plan.

pub mod aggregate;
pub(crate) mod cost;
pub mod filter_lineage;
pub(crate) mod join;
pub(crate) mod physical;
pub mod properties;
pub(crate) mod prune;
pub(crate) mod recursive;
pub(crate) mod search;

use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Display;
use std::sync::Arc;

pub use cost::PhysicalCost;
pub use cost::cardinality;
pub use cost::profile as cost_profile;
pub use cost::profile::CostProfile;
pub use cost::scan_work::estimate_joined_scan_work;
pub(crate) use cost::size;
pub use cost::size::FanoutEstimate;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::split_conjunction_ref;
use goose_vector::TableSource;
pub use join::build_side;
pub use join::build_side::BuildSide;
pub use join::build_side::LeftBuild;
pub use join::build_side::WitnessSpec;
pub use join::can_partition_uncorrelated_mark_in;
pub use join::distribution_keys;
pub use join::is_unfiltered_membership;
pub use join::keys as join_keys;
pub(crate) use join::sorted::MergeJoinOrder;
pub(crate) use join::sorted::SortedJoinPlan;
pub use join::swap_build_side;
pub use physical::PhysicalCteDef;
pub use physical::PhysicalPlan;
pub use physical::ScanPruning;
pub use physical::VerifyError;
pub use physical::VerifyErrorKind;
pub(crate) use properties::DeliveredDist;
pub(crate) use properties::DistributionReq;
pub use properties::EnforceAction;
use properties::OutputLayout;
pub(crate) use properties::PropKey;
pub(crate) use properties::RequiredProps;
pub use properties::hash_partitioning;
pub(crate) use prune::prune_join_outputs;
pub use search::trace::CandidateStatus;
pub use search::trace::PhysicalCandidateTrace;
pub use search::trace::PhysicalPlannerTrace;
pub use search::trace::PhysicalTraceNode;
pub use search::trace::PhysicalTraceOptions;

use crate::config::ExecutionConfig;
use crate::error::ExecError;
use crate::operators::hash_agg::HashAggMode;

fn join_display<T: Display>(items: &[T]) -> String {
    items
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn all_field_keys(schema: &Schema) -> HashSet<ColumnId> {
    schema
        .fields
        .iter()
        .map(Field::column_id)
        .filter(|id| id.is_bound())
        .collect()
}

fn default_key_positions(default_groups: &[Vec<ScalarValue>], positions: &[usize]) -> Vec<usize> {
    if default_groups.is_empty() {
        Vec::new()
    } else {
        positions.to_vec()
    }
}

pub fn wrap_single_exchange(plan: PhysicalPlan, num_workers: usize) -> PhysicalPlan {
    OutputLayout::partition(Partitioning::Single, num_workers, false).enforce(plan)
}

/// Plans queries against a catalog and optional statistics. Search state
/// belongs to one planning call and can reuse the optimizer's logical memo.
pub struct PhysicalPlanner<'a> {
    pub config: &'a ExecutionConfig,
    pub catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    pub stats: Option<&'a dyn goose_ir::StatisticsProvider>,
}

impl<'a> PhysicalPlanner<'a> {
    pub fn new(
        config: &'a ExecutionConfig,
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    ) -> Self {
        Self::new_with_stats(config, catalog, None)
    }

    pub fn new_with_stats(
        config: &'a ExecutionConfig,
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        stats: Option<&'a dyn goose_ir::StatisticsProvider>,
    ) -> Self {
        Self {
            config,
            catalog,
            stats,
        }
    }

    pub fn plan(&self, logical: &LogicalPlan) -> exn::Result<PhysicalPlan, ExecError> {
        self.plan_for_workers(logical, 1)
    }

    /// Plan exchange boundaries for the requested pool width, including workers still joining.
    pub fn plan_for_workers(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        Ok(self.plan_with_choices(logical, target_workers, false)?.0)
    }

    /// Explain the alternatives considered by the same search used for execution.
    #[cfg(feature = "test-utils")]
    pub fn explain_for_workers(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
    ) -> exn::Result<String, ExecError> {
        let (physical, choices) = self.plan_with_choices(logical, target_workers, true)?;
        let pruning = physical.scan_pruning(self.catalog)?;
        Ok(Self::display_choices(&physical, &choices, &pruning))
    }

    /// Format the plan and its optional optimizer cost trace without replanning.
    pub fn display_choices(
        physical: &PhysicalPlan,
        choices: &[String],
        pruning: &ScanPruning<'_>,
    ) -> String {
        let mut tree = physical.display_tree_with_pruning(pruning);
        if !choices.is_empty() {
            tree.push_str("\n== Physical alternatives ==\n");
            tree.push_str(&choices.join("\n"));
        }
        tree
    }

    /// Plan a top-level sink statement over `input` using the configured execution mode.
    pub fn plan_sink(
        &self,
        input: &LogicalPlan,
        spec: &goose_ir::SinkSpec,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        Ok(self
            .plan_optional_sink_with_choices(input, Some(spec), 1, false)?
            .0)
    }

    /// Plan the query and optionally retain the physical search trace.
    pub fn plan_with_choices(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
        trace: bool,
    ) -> exn::Result<(PhysicalPlan, Vec<String>), ExecError> {
        self.plan_optional_sink_with_choices(logical, None, target_workers, trace)
    }

    /// Plan using a caller-supplied [`goose_ir::memo::PlanMemo`] so interned `PlanId`s
    /// and cached `LogicalProperties` are reused with zero duplicate work.
    pub fn plan_with_memo(
        &self,
        logical: &LogicalPlan,
        memo: &mut goose_ir::memo::PlanMemo,
        target_workers: usize,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        Ok(self
            .plan_optional_sink_with_memo_and_trace(
                logical,
                None,
                memo,
                target_workers,
                false,
                false,
            )?
            .0)
    }

    /// Plan the query and capture the structured, human-readable [`PhysicalPlannerTrace`].
    #[cfg(feature = "test-utils")]
    pub fn plan_with_trace(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
    ) -> exn::Result<(PhysicalPlan, PhysicalPlannerTrace), ExecError> {
        let mut memo = goose_ir::memo::PlanMemo::new();
        self.plan_with_memo_and_trace(logical, &mut memo, target_workers)
    }

    /// Plan the query with a caller-supplied `PlanMemo` and return the [`PhysicalPlannerTrace`].
    #[cfg(feature = "test-utils")]
    pub fn plan_with_memo_and_trace(
        &self,
        logical: &LogicalPlan,
        memo: &mut goose_ir::memo::PlanMemo,
        target_workers: usize,
    ) -> exn::Result<(PhysicalPlan, PhysicalPlannerTrace), ExecError> {
        let (plan, _, trace) = self.plan_optional_sink_with_memo_and_trace(
            logical,
            None,
            memo,
            target_workers,
            false,
            true,
        )?;
        Ok((
            plan,
            trace.unwrap_or_else(|| {
                PhysicalPlannerTrace::new(self.config.planning_workers(target_workers))
            }),
        ))
    }

    /// Plan a query or top-level sink statement and optionally retain the physical search trace.
    fn plan_optional_sink_with_choices(
        &self,
        logical: &LogicalPlan,
        sink: Option<&goose_ir::SinkSpec>,
        target_workers: usize,
        trace: bool,
    ) -> exn::Result<(PhysicalPlan, Vec<String>), ExecError> {
        let mut memo = goose_ir::memo::PlanMemo::new();
        let (phys, choices, _) = self.plan_optional_sink_with_memo_and_trace(
            logical,
            sink,
            &mut memo,
            target_workers,
            trace,
            false,
        )?;
        Ok((phys, choices))
    }

    /// Unified memoized physical planning entry point shared by `plan()`, `plan_with_memo()`,
    /// `plan_with_trace()`, and `plan_optional_sink_with_choices()`.
    pub fn plan_optional_sink_with_memo_and_trace(
        &self,
        logical: &LogicalPlan,
        sink: Option<&goose_ir::SinkSpec>,
        memo: &mut goose_ir::memo::PlanMemo,
        target_workers: usize,
        trace_choices: bool,
        trace_tree: bool,
    ) -> exn::Result<(PhysicalPlan, Vec<String>, Option<PhysicalPlannerTrace>), ExecError> {
        if goose_ir::recursion::has_recursive_cte(logical) {
            let (body, recursive) = goose_ir::recursion::detach(logical.clone());
            let (plan, choices, trace) = self.plan_optional_sink_with_memo_and_trace(
                &body,
                sink,
                memo,
                target_workers,
                trace_choices,
                trace_tree,
            )?;
            let plan = self.attach_recursive_unions(plan, recursive, target_workers)?;
            return Ok((plan, choices, trace));
        }
        let subquery = logical.any_expr(&mut |expr| {
            matches!(
                expr,
                Expr::OuterColumn { .. }
                    | Expr::Exists { .. }
                    | Expr::InSubquery { .. }
                    | Expr::ScalarSubquery(_)
            )
        });
        if subquery {
            return Err(exn::Exn::new(ExecError::internal(
                "Subqueries must be decorrelated before physical planning",
            )));
        }
        let num_workers = self.config.planning_workers(target_workers);
        let mut sizes = size::PlanSizer::new_with_stats(self.catalog, self.stats);
        sizes.trace = trace_choices.then(Vec::new);
        let mut engine =
            search::PhysicalSearchEngine::new(self, memo, &mut sizes, num_workers, trace_tree);
        let mut phys = match sink {
            Some(spec) => self.plan_sink_node(logical, spec, num_workers, &mut engine)?,
            None => {
                let winner = engine.optimize_root(logical, &RequiredProps::any(num_workers))?;
                (*winner.plan).clone()
            }
        };
        let tree_trace = engine.into_trace();
        let root_req = all_field_keys(&phys.schema());
        prune_join_outputs(&mut phys, &root_req, self.catalog);
        build_side::prepare(&mut phys, self.catalog);
        #[cfg(debug_assertions)]
        phys.verify_for_workers(num_workers).map_err(|err| {
            exn::Exn::new(ExecError::internal(format!(
                "Physical plan verification failed: {err}\n{}",
                phys.display_tree()
            )))
        })?;
        Ok((phys, sizes.trace.unwrap_or_default(), tree_trace))
    }

    fn plan_sink_node(
        &self,
        input: &LogicalPlan,
        spec: &goose_ir::SinkSpec,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        // Each worker writes a file for every partition value it holds. Hashing
        // rows by the partition columns gives each value a single writer.
        let input_schema = input.schema();
        let part_exprs = (num_workers > 1
            && (!spec.partition_by.is_empty() || !spec.options.iceberg_partitions.is_empty())
            && !spec.is_single_file_target()
            && !matches!(spec.format, SinkFormat::Memory | SinkFormat::Custom(_)))
        .then(|| {
            // Route equal source tuples together. Non-injective transforms may still
            // produce multiple files for the same transformed partition.
            spec.partition_by
                .iter()
                .chain(
                    spec.options
                        .iceberg_partitions
                        .iter()
                        .map(|p| &p.source_col),
                )
                .map(|name| Some(col_ref(input_schema.field(input_schema.index_of(name)?))))
                .collect::<Option<Vec<_>>>()
        })
        .flatten();
        let mut inp = match &part_exprs {
            Some(keys) => {
                engine.prepare_root(input);
                let winner = engine.plan_soft_pref_winner(
                    input,
                    goose_ir::memo::ScopeId::EMPTY,
                    search::CteEnvId::EMPTY,
                    search::HashPreference::new(keys),
                )?;
                let inp = (*winner.plan).clone();
                // A single stream, or a hash on any subset of the partition
                // columns, already gives every partition value one writer.
                let schema = inp.schema_ref();
                let dist_req = DistributionReq::HashSubset {
                    keys: keys
                        .iter()
                        .map(|e| PropKey::from_expr(e, &schema))
                        .collect(),
                    workers: num_workers,
                };
                if num_workers <= 1
                    || winner
                        .delivered
                        .dist
                        .satisfies(&dist_req, num_workers, &schema, None)
                {
                    inp
                } else {
                    properties::exchange(inp, Partitioning::Hash(keys.clone(), num_workers))
                }
            }
            None => {
                let winner = engine.optimize_root(input, &RequiredProps::any(num_workers))?;
                (*winner.plan).clone()
            }
        };
        if spec.is_single_file_target() {
            inp = wrap_single_exchange(inp, num_workers);
        }
        Ok(PhysicalPlan::Sink {
            input: Box::new(inp),
            spec: spec.clone(),
        })
    }

    /// Elide `FilterExec` conjuncts that the optimizer already pushed into `spec.filters`
    /// and that the concrete `TableSource` guarantees to evaluate exactly inside
    /// `MorselScanExec`. Never mutates `spec.filters` and never elides filters above a
    /// limited scan (`spec.limit.is_some()`), because `LIMIT -> FILTER` is not equivalent
    /// to `FILTER -> LIMIT`.
    fn elide_exact_scan_filters(&self, inp: PhysicalPlan, predicate: &Expr) -> PhysicalPlan {
        let PhysicalPlan::Scan { spec } = inp else {
            return PhysicalPlan::Filter {
                input: Box::new(inp),
                predicate: predicate.clone(),
            };
        };
        if spec.limit.is_some() || spec.filters.is_empty() {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        }
        let Some(ts) = self.catalog.get(&spec.table_name) else {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        };
        let Ok(full_schema) = spec.filter_schema() else {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        };
        let output_schema = if spec.has_scan_fields() {
            spec.try_projected_schema().ok()
        } else {
            spec.projection
                .as_ref()
                .and_then(|indices| full_schema.project(indices).ok())
        };
        let scan_slots_match = |expr: &Expr| -> bool {
            if spec.has_scan_fields() {
                let Some(projected) = output_schema.as_ref() else {
                    return false;
                };
                return !expr.any_expr(&mut |node| {
                    matches!(node, Expr::Column { .. })
                        && goose_ir::properties::column_slot(node, projected).is_none_or(|proj_i| {
                            let proj_id = projected.field(proj_i).column_id();
                            goose_ir::properties::column_slot(node, &full_schema).is_none_or(
                                |full_i| full_schema.field(full_i).column_id() != proj_id,
                            )
                        })
                });
            }
            let (Some(projected), Some(indices)) =
                (output_schema.as_ref(), spec.projection.as_deref())
            else {
                return true;
            };
            !expr.any_expr(&mut |node| {
                matches!(node, Expr::Column { .. })
                    && goose_ir::properties::column_slot(node, projected)
                        .and_then(|i| indices.get(i))
                        .is_none_or(|&scan_i| {
                            goose_ir::properties::column_slot(node, &full_schema) != Some(scan_i)
                        })
            })
        };
        let normalize_in_scan = |expr: &Expr| -> Option<Expr> {
            let mut ok = true;
            let normalized =
                goose_ir::transform_expr_up_infallible(expr.clone(), &mut |node| match &node {
                    Expr::Column {
                        id,
                        qualifier,
                        name,
                        data_type,
                    } => match full_schema.resolve_column(*id, qualifier.as_deref(), name) {
                        Some(slot) => goose_ir::Transformed::yes(Expr::Column {
                            id: ColumnId(slot as u32 + 1),
                            qualifier: None,
                            name: full_schema.field(slot).name.clone(),
                            data_type: data_type.clone(),
                        }),
                        None => {
                            ok = false;
                            goose_ir::Transformed::no(node)
                        }
                    },
                    _ => goose_ir::Transformed::no(node),
                })
                .data;
            ok.then_some(normalized)
        };
        let exact_pushed: Vec<Expr> = spec
            .filters
            .iter()
            .filter(|pushed| {
                let refs_derived = spec.has_sub_columns()
                    && pushed.any_expr(&mut |node| match node {
                        Expr::Column {
                            id,
                            qualifier,
                            name,
                            ..
                        } => spec
                            .schema
                            .resolve_column(*id, qualifier.as_deref(), name)
                            .is_none(),
                        _ => false,
                    });
                if refs_derived && !ts.supports_native_sub_column_scan() {
                    return false;
                }
                if spec.has_scan_fields() {
                    ts.supports_exact_sub_column_filter(pushed, &spec.scan_fields)
                } else {
                    ts.supports_exact_filter(pushed)
                }
            })
            .filter_map(normalize_in_scan)
            .collect();
        if exact_pushed.is_empty() {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        }
        let mut residual = Vec::new();
        let mut elided_any = false;
        for c in split_conjunction_ref(predicate) {
            let covered = scan_slots_match(c)
                && normalize_in_scan(c).is_some_and(|norm| exact_pushed.contains(&norm));
            if covered {
                elided_any = true;
            } else {
                residual.push(c.clone());
            }
        }
        if !elided_any {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        }
        let scan_node = PhysicalPlan::Scan { spec };
        match combine_conjunction(residual) {
            Some(rem) => PhysicalPlan::Filter {
                input: Box::new(scan_node),
                predicate: rem,
            },
            None => scan_node,
        }
    }
}

pub(crate) fn hash_or_single_partitioning(
    keys: &[Expr],
    positions: &[usize],
    num_workers: usize,
) -> Partitioning {
    if keys.is_empty() {
        Partitioning::Single
    } else {
        Partitioning::Hash(partition_keys(keys, positions), num_workers)
    }
}

fn partition_keys(group_keys: &[Expr], positions: &[usize]) -> Vec<Expr> {
    if positions.is_empty() {
        group_keys.to_vec()
    } else {
        positions.iter().map(|&i| group_keys[i].clone()).collect()
    }
}

/// Estimate projected scan work, including columns needed only to evaluate filters.
pub fn estimate_scan_work(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u64 {
    estimate_scan_work_with_stats(spec, catalog, None)
}

pub fn estimate_scan_work_with_stats(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> u64 {
    let mut spec = spec.clone();
    spec.projection = physical::extend_projection_with_filters(&spec);
    let output_work = size::PlanSizer::new_with_stats(catalog, stats)
        .scan(&spec, &spec.filters)
        .est_bytes;
    // A highly selective row predicate can still require every storage group. A pushed
    // LIMIT, on the other hand, may stop the scan before all candidate groups are read.
    if spec.limit.is_some() {
        return output_work;
    }
    let input_bytes = catalog.get(&spec.table_name).and_then(|source| {
        source.estimated_scan_input_bytes(spec.projection.as_deref(), &spec.filters)
    });
    output_work.max(input_bytes.unwrap_or_default())
}
