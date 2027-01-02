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

//! Physical EXPLAIN output.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::JoinType;
use goose_ir::PlanId;
use goose_ir::SinkFormat;
use goose_ir::display::CteLabels;
use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_vector::TableSource;
use goose_vector::source::PlannedFilePruning;

use crate::error::ExecError;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::BuildSide;
use crate::planner::LeftBuild;
use crate::planner::PhysicalPlan;
use crate::planner::join_display;

/// Metadata captured once for the selected physical scans, before execution.
#[derive(Default)]
pub struct ScanPruning<'a> {
    scans: HashMap<PlanId, (&'a goose_ir::TableScanSpec, Option<PlannedFilePruning>)>,
}

impl ScanPruning<'_> {
    pub(crate) fn for_profile(&self, id: PlanId, table: &str) -> Option<PlannedFilePruning> {
        let (spec, counts) = self.scans.get(&id)?;
        (spec.table_name == table).then_some(*counts).flatten()
    }

    pub(crate) fn spec(&self, id: PlanId) -> Option<&goose_ir::TableScanSpec> {
        self.scans.get(&id).map(|(spec, _)| *spec)
    }
}

impl PhysicalPlan {
    pub fn scan_pruning(
        &self,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<ScanPruning<'_>, ExecError> {
        let mut scans = Vec::new();
        let mut next = 0;
        self.visit(&mut |node| {
            if let Self::Scan { spec } = node {
                scans.push((PlanId::new(next), spec));
            }
            next += 1;
        });
        let mut pruning = ScanPruning::default();
        let mut cache = HashMap::new();
        for (id, spec) in scans {
            let name = spec.table_name.as_str();
            let Some(source) = catalog.get(name) else {
                pruning.scans.insert(id, (spec, None));
                continue;
            };
            let entry = cache.entry((name, spec.filters.as_slice()));
            // Metadata I/O remains shared by equivalent scans. Its result
            // is attached independently to each physical occurrence.
            let counts = match entry {
                std::collections::hash_map::Entry::Occupied(slot) => *slot.get(),
                std::collections::hash_map::Entry::Vacant(slot) => *slot.insert(
                    source
                        .planned_file_pruning(&spec.filters)
                        .map_err(ExecError::from_io)?,
                ),
            };
            pruning.scans.insert(id, (spec, counts));
        }
        Ok(pruning)
    }

    pub fn display_tree(&self) -> String {
        self.display_tree_with_pruning(&ScanPruning::default())
    }

    pub(crate) fn display_tree_with_pruning(&self, pruning: &ScanPruning<'_>) -> String {
        self.explain_tree(pruning).render(ExplainFormat::Text)
    }

    pub fn explain_tree(&self, pruning: &ScanPruning<'_>) -> ExplainNode {
        self.fmt_node(&CteLabels::default(), pruning, &mut 0)
    }

    #[stacksafe::stacksafe]
    fn fmt_node(
        &self,
        labels: &CteLabels,
        pruning: &ScanPruning<'_>,
        next: &mut u32,
    ) -> ExplainNode {
        let id = PlanId::new(*next);
        *next += 1;
        let mut node = match self {
            Self::Scan { spec } => {
                let counts = pruning.for_profile(id, &spec.table_name);
                ExplainNode::scan("MorselScanExec", spec, labels)
                    .optional(
                        "key_sets",
                        (!spec.key_sets.is_empty()).then_some(spec.key_sets.len()),
                    )
                    .optional("limit", spec.limit)
                    .optional(
                        "planned_pruned_files",
                        counts.map(|c| format!("{}/{}", c.pruned_files, c.total_files)),
                    )
            }
            Self::OrderedProducer { .. } => ExplainNode::new("OrderedProducerExec"),
            Self::Values { rows, .. } => ExplainNode::new("ValuesExec").attr("rows", rows.len()),
            Self::EmptyRelation {
                produce_one_row, ..
            } => ExplainNode::new("EmptyRelationExec").attr("one_row", produce_one_row),
            Self::Filter { predicate, .. } => {
                ExplainNode::new("FilterExec").attr("predicate", predicate)
            }
            Self::Project { exprs, schema, .. } => {
                let items = exprs
                    .iter()
                    .enumerate()
                    .map(|(i, e)| match schema.fields.get(i) {
                        Some(field) if field.name != e.output_name() => {
                            format!("{e} AS {}", field.name)
                        }
                        _ => e.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                ExplainNode::new("ProjectExec").attr("exprs", format!("[{items}]"))
            }
            Self::HashAgg {
                group_exprs,
                aggr_exprs,
                mode,
                ..
            } => {
                let label = match mode {
                    HashAggMode::RollupPartial(_) => "RollupPartial",
                    HashAggMode::RollupPrunedPartial(_) => "RollupPrunedPartial",
                    HashAggMode::Rollup => "Rollup",
                    HashAggMode::Partial => "Partial",
                    HashAggMode::Final => "Final",
                    HashAggMode::Single => "Single",
                };
                ExplainNode::new("HashAggExec")
                    .attr("phase", label)
                    .attr("keys", format!("[{}]", join_display(group_exprs)))
                    .attr("aggs", format!("[{}]", join_display(aggr_exprs)))
            }
            Self::HashJoin {
                build_side,
                join_type,
                on,
                filter,
                null_equals_null,
                output_projection,
                ..
            } => {
                let ons: Vec<_> = on
                    .iter()
                    .enumerate()
                    .map(|(idx, (l, r))| {
                        let op = if null_equals_null.get(idx) == Some(&true) {
                            "IS NOT DISTINCT FROM"
                        } else {
                            "="
                        };
                        format!("{l} {op} {r}")
                    })
                    .collect();
                let side = match build_side {
                    BuildSide::Right => "right",
                    BuildSide::Left(LeftBuild::Membership { .. })
                        if *join_type == JoinType::Inner =>
                    {
                        "right (filtered by grouped probe)"
                    }
                    BuildSide::Left(LeftBuild::Membership { .. }) => "left (membership filter)",
                    BuildSide::Left(LeftBuild::Witness(_)) => "left (witness)",
                };
                let operator = if self.range_spec().is_some() {
                    "RangeJoinExec"
                } else {
                    "HashJoinExec"
                };
                ExplainNode::new(operator)
                    .attr("join_type", join_type)
                    .attr("on", format!("[{}]", ons.join(", ")))
                    .optional("filter", filter.as_ref())
                    .optional(
                        "pruned_cols",
                        output_projection
                            .as_ref()
                            .map(|(l, r)| format!("({}+{})", l.len(), r.len())),
                    )
                    .attr("build", side)
            }
            Self::AsofJoin {
                join_type,
                on,
                left_time,
                right_time,
                match_op,
                ..
            } => {
                let keys = on
                    .iter()
                    .map(|(l, r)| format!("{l} = {r}"))
                    .collect::<Vec<_>>();
                ExplainNode::new("AsofJoinExec")
                    .attr("join_type", format!("{join_type:?}"))
                    .attr("on", format!("[{}]", keys.join(", ")))
                    .attr("match", format!("{left_time} {match_op} {right_time}"))
            }
            Self::Sort { exprs, .. } => {
                ExplainNode::new("SortExec").attr("exprs", format!("[{}]", join_display(exprs)))
            }
            Self::TopN { exprs, fetch, .. } => ExplainNode::new("TopNExec")
                .attr("fetch", fetch)
                .attr("exprs", format!("[{}]", join_display(exprs))),
            Self::Limit { skip, fetch, .. } => ExplainNode::new("LimitExec")
                .attr("skip", skip)
                .optional("fetch", *fetch),
            Self::Distinct { .. } => ExplainNode::new("DistinctExec"),
            Self::Union { .. } => ExplainNode::new("UnionExec"),
            Self::Exchange { partitioning, .. } => {
                ExplainNode::new("ShuffleExchangeExec").attr("partitioning", partitioning)
            }
            Self::Unnest {
                exprs,
                fields,
                outer_on,
                ..
            } => ExplainNode::new("UnnestExec")
                .attr("arrays", exprs.len())
                .optional("ordinality", fields.get(exprs.len()).map(|f| &f.name))
                .optional("outer_on", outer_on.as_ref()),
            Self::Expand { projections, .. } => {
                ExplainNode::new("ExpandExec").attr("grouping_sets", projections.len())
            }
            Self::Window {
                window_exprs,
                partition_limit,
                partial,
                schema,
                ..
            } => {
                let out_offset = schema.len().saturating_sub(window_exprs.len());
                let exprs = window_exprs
                    .iter()
                    .enumerate()
                    .map(|(i, w)| {
                        let name = schema
                            .fields
                            .get(out_offset + i)
                            .map_or("", |f| f.name.as_str());
                        format!("{w} AS {name}")
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                ExplainNode::new("WindowExec")
                    .optional("phase", partial.then_some("Partial"))
                    .attr("exprs", format!("[{exprs}]"))
                    .optional("partition_limit", *partition_limit)
            }
            Self::WithCtes { ctes, body } => {
                let mut node = ExplainNode::new("WithCtesExec");
                for cte in ctes {
                    node.children.push(
                        ExplainNode::new("SharedCteExec")
                            .attr("id", labels.label(cte.id))
                            .child(cte.plan.fmt_node(labels, pruning, next)),
                    );
                }
                return node
                    .child(ExplainNode::new("Body").child(body.fmt_node(labels, pruning, next)));
            }
            Self::RecursiveUnion {
                id,
                distinct,
                max_iterations,
                ..
            } => ExplainNode::new("RecursiveUnionExec")
                .attr("id", labels.label(*id))
                .attr("distinct", distinct)
                .attr("max_iterations", max_iterations),
            Self::CteRef { id, .. } => ExplainNode::new("CteRefExec").attr("id", labels.label(*id)),
            Self::ExchangeSource { exchange_id, .. } => {
                ExplainNode::new("ExchangeSourceExec").attr("id", exchange_id)
            }
            Self::Sink { spec, .. } => {
                let options = &spec.options;
                ExplainNode::new("SinkExec")
                    .attr("format", spec.format.as_str())
                    .attr("mode", spec.write_mode.as_str())
                    .attr("profile", options.profile.as_str())
                    .attr("target", &spec.target_path)
                    .optional("table", spec.table_name.as_ref())
                    .optional(
                        "format_version",
                        (spec.format == SinkFormat::Iceberg)
                            .then(|| format!("v{}", options.effective_iceberg_format_version())),
                    )
                    .sink_options(spec)
                    .optional(
                        "format_options",
                        (!options.format_options.is_empty()).then(|| {
                            format!("{:?}", options.format_options.keys().collect::<Vec<_>>())
                        }),
                    )
            }
        };
        self.for_each_child(|child| node.children.push(child.fmt_node(labels, pruning, next)));
        node
    }
}
