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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::LogicalPlan;
use goose_ir::LogicalPlan as L;
use goose_ir::PlanId;
use goose_ir::StatisticsProvider;
use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_ir::stats::Estimate;
use goose_ir::stats::cardinality::LogicalCardinalities;
use goose_ir::stats::cardinality::profile_cardinalities;

use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::ProfileHashAggMode;
use crate::metrics::ProfileOperatorKind;
use crate::metrics::ProfileOperatorKind as K;
use crate::planner::ScanPruning;

/// Compare actual and estimated rows only when the operator and its input relations
/// uniquely identify both ends. Physical splits, fused operators and repeated scans
/// can otherwise assign a plausible-looking error to the wrong operator.
#[derive(Default)]
pub struct CardinalityProfile {
    estimates: HashMap<Key, Option<Estimate<f64>>>,
    domains: HashMap<Key, usize>,
    result_rows: Option<Estimate<f64>>,
    details: HashMap<Key, String>,
    pushed_filters: HashSet<Key>,
    // The normalized input domain cannot distinguish a scan from another
    // occurrence of the same table. Retain exact descriptors only for
    // repeated tables. LIMIT scans remain incomparable to an emitted batch.
    repeated_scans: HashMap<goose_ir::TableScanSpec, (Option<Estimate<f64>>, String)>,
}

type Key = (ProfileOperatorKind, Vec<usize>);

// Intern row-changing subtrees. A partial aggregate pushed below a join changes
// the input of that join, even when the same tables occur on both sides.
pub fn output_domain(domains: &mut HashMap<Key, usize>, key: &Key) -> usize {
    if let ([child], K::Sort | K::Project | K::ExchangeSource { .. } | K::ShuffleExchange) =
        (key.1.as_slice(), &key.0)
    {
        return *child;
    }
    let next = domains.len() + 1;
    *domains.entry(key.clone()).or_insert(next)
}

/// Point errors and certificate violations require different evidence.
#[derive(Default, Debug)]
pub struct CardinalitySummary {
    pub max_q_error: Option<f64>,
    pub matched: usize,
    pub operators: usize,
    pub zero_actual: usize,
    pub bound_violations: usize,
}

impl CardinalityProfile {
    #[cfg(feature = "test-utils")]
    pub(crate) fn pushed_filters_len(&self) -> usize {
        self.pushed_filters.len()
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn with_result_rows(estimate: Estimate<f64>) -> Self {
        Self {
            result_rows: Some(estimate),
            ..Default::default()
        }
    }
    pub fn new(plan: &LogicalPlan, stats: &dyn StatisticsProvider) -> Self {
        Self::new_with_sink(plan, false, stats)
    }

    pub fn new_with_sink(
        plan: &LogicalPlan,
        has_sink: bool,
        stats: &dyn StatisticsProvider,
    ) -> Self {
        let mut result = Self::default();
        let rows = profile_cardinalities(plan, stats);
        result.result_rows = rows.get(plan).map(|estimate| estimate.output);
        let mut scans = HashMap::new();
        let _ = plan.try_visit(&mut |node| {
            if let LogicalPlan::TableScan(scan) = node {
                *scans.entry(scan.table_name.as_str()).or_insert(0_usize) += 1;
            }
            Ok::<(), std::convert::Infallible>(())
        });
        let root_domain = result.collect(plan, &rows, &scans);
        if has_sink {
            let one = Estimate::Exact {
                value: 1.0,
                source: goose_ir::stats::Provenance::Logical,
            };
            result.result_rows = Some(one);
            let key = (ProfileOperatorKind::Sink, vec![root_domain]);
            output_domain(&mut result.domains, &key);
            result.estimates.insert(key, Some(one));
        }
        result
    }

    #[stacksafe::stacksafe]
    fn collect(
        &mut self,
        p: &LogicalPlan,
        rows: &LogicalCardinalities<'_>,
        scans: &HashMap<&str, usize>,
    ) -> usize {
        let mut sources: Vec<_> = p
            .children()
            .into_iter()
            .map(|c| self.collect(c, rows, scans))
            .collect();

        let kind = match p {
            L::TableScan(s) => K::Scan {
                table_name: s.table_name.clone(),
            },
            L::Filter { .. } => K::Filter,
            L::Project { .. } => K::Project,
            L::Aggregate { .. } => K::HashAgg(ProfileHashAggMode::Single),
            L::Join { kind, .. } => match kind {
                goose_ir::JoinKind::Regular(_) | goose_ir::JoinKind::MarkIn(_) => K::HashJoin,
                goose_ir::JoinKind::Asof(_) => K::AsofJoin,
            },
            L::Sort { .. } => K::Sort,
            L::Limit {
                input,
                skip: 0,
                fetch: Some(fetch),
            } if matches!(
                input.as_ref(),
                L::Sort { input: source, exprs }
                    if *fetch > 0
                        || exprs.iter().all(|s| {
                            goose_function::expr_is_infallible(&s.expr, Some(&source.schema_ref()))
                        })
            ) =>
            {
                K::TopN
            }
            L::Limit { .. } => K::Limit,
            L::Window { .. } => K::Window,
            L::Unnest { .. } => K::Unnest,
            L::Union { .. } => K::Union,
            L::Values { rows, schema } => {
                if rows.is_empty() || (rows.len() == 1 && schema.is_empty()) {
                    K::EmptyRelation
                } else {
                    K::Values
                }
            }
            L::CteRef { id, .. } => K::CteScan { id: Some(*id) },
            L::WithCtes { .. } => return *sources.last().expect("CTE body"),
        };
        if matches!(kind, K::HashJoin) {
            sources.sort_unstable();
        }
        let key = (kind, sources);
        fn expressions<T: ToString>(items: &[T]) -> String {
            items
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        }
        let detail = match p {
            L::Sort { exprs, .. } => format!("order by {}", expressions(exprs)),
            L::Limit {
                input,
                skip: 0,
                fetch: Some(_),
            } if matches!(key.0, K::TopN) => {
                let L::Sort { exprs, .. } = input.as_ref() else {
                    unreachable!("K::TopN requires a Sort child")
                };
                format!("order by {}", expressions(exprs))
            }
            L::Aggregate { group_exprs, .. } if !group_exprs.is_empty() => {
                format!("group by {}", expressions(group_exprs))
            }
            L::Filter { predicate, .. } => predicate.to_string(),
            L::TableScan(spec) => spec
                .filters
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" AND "),
            L::Join {
                left,
                right,
                kind: goose_ir::JoinKind::Regular(_) | goose_ir::JoinKind::MarkIn(_),
                condition,
                ..
            } => {
                let (mut on, filter) = goose_ir::split_join_condition(
                    condition.as_ref(),
                    &left.schema_ref(),
                    &right.schema_ref(),
                );
                if let L::Join {
                    kind: goose_ir::JoinKind::MarkIn(spec),
                    ..
                } = p
                {
                    on.push((spec.left_expr.clone(), spec.right_expr.clone()));
                }
                on.iter()
                    .map(|(l, r)| format!("{l} = {r}"))
                    .chain(filter.iter().map(ToString::to_string))
                    .collect::<Vec<_>>()
                    .join(" AND ")
            }
            _ => String::new(),
        };
        if let L::TableScan(spec) = p
            && spec.limit.is_none()
            && scans.get(spec.table_name.as_str()).is_some_and(|&n| n > 1)
        {
            let estimate = rows.get(p).map(|r| r.output);
            self.repeated_scans
                .entry(spec.clone())
                .and_modify(|(prior, _)| {
                    if *prior != estimate {
                        *prior = None;
                    }
                })
                .or_insert_with(|| (estimate, detail.clone()));
        }
        if !detail.is_empty() {
            self.details.entry(key.clone()).or_insert(detail);
        }
        // An exact pushed predicate can disappear from the physical pipeline. Its
        // presence in both the logical filter and the scan leaves the same domain
        // for the parent. Retain the filter's own estimate when it does execute.
        if let L::Filter { input, predicate } = p
            && let L::TableScan(scan) = input.as_ref()
            && scans.get(scan.table_name.as_str()) == Some(&1)
            && goose_ir::split_conjunction_ref(predicate)
                .into_iter()
                .all(|e| scan.filters.contains(e))
        {
            self.pushed_filters.insert(key.clone());
        }
        let domain = if self.pushed_filters.contains(&key) {
            key.1[0]
        } else {
            output_domain(&mut self.domains, &key)
        };
        self.estimates
            .entry(key)
            .and_modify(|v| *v = None)
            .or_insert_with(|| {
                // The source may emit a full batch before its parent enforces LIMIT.
                if matches!(p, L::TableScan(spec) if spec.limit.is_some()) {
                    None
                } else {
                    rows.get(p).map(|e| e.output)
                }
            });
        domain
    }

    pub fn format(self, profile: &ExecutionProfile) -> String {
        self.format_tree(profile, true)
    }

    pub fn format_tree(self, profile: &ExecutionProfile, verbose: bool) -> String {
        self.format_with_search(profile, verbose, &ScanPruning::default(), |_, _| {})
    }

    pub fn format_with_search(
        self,
        profile: &ExecutionProfile,
        verbose: bool,
        pruning: &ScanPruning<'_>,
        write_search: impl FnOnce(&mut String, &HashMap<String, Option<usize>>),
    ) -> String {
        self.explain_tree(profile, verbose, ExplainFormat::Text, pruning, write_search)
            .render(ExplainFormat::Text)
    }

    pub fn explain_tree(
        mut self,
        profile: &ExecutionProfile,
        verbose: bool,
        format: ExplainFormat,
        pruning: &ScanPruning<'_>,
        write_search: impl FnOnce(&mut String, &HashMap<String, Option<usize>>),
    ) -> ExplainNode {
        let (summary, by_node) = self.assess(profile, pruning);
        let mut scans = HashMap::new();
        // TEXT profiles retain the recorded operator names, including execution IDs.
        // JSON exposes CTE references as attributes with document-local labels.
        let labels = (format == ExplainFormat::Json).then(Default::default);
        let mut root =
            crate::metrics::analysis_tree::build(profile, &by_node, verbose, &mut scans, labels);
        root.metric("bound_violations", summary.bound_violations);
        root.metric(
            "max_q_error",
            summary
                .max_q_error
                .map_or_else(|| "unknown".to_owned(), |v| v.to_string()),
        );
        root.metric("matched", summary.matched);
        root.metric("operators", summary.operators);
        root.metric("zero_actual", summary.zero_actual);
        let mut search = String::new();
        if verbose {
            write_search(&mut search, &scans);
        }
        root.optional("join_search", (!search.is_empty()).then_some(search))
    }

    pub fn summary(mut self, profile: &ExecutionProfile) -> CardinalitySummary {
        self.assess(profile, &ScanPruning::default()).0
    }

    fn assess(
        &mut self,
        profile: &ExecutionProfile,
        pruning: &ScanPruning<'_>,
    ) -> (
        CardinalitySummary,
        crate::metrics::analysis_tree::Estimates<'_>,
    ) {
        let mut observed = Observed {
            numbering: super::position::Numbering::new(profile),
            stages: &profile.exchange_profiles,
            visited: HashMap::new(),
            domains: &mut self.domains,
            pushed_filters: &self.pushed_filters,
            records: Vec::new(),
            counts: HashMap::new(),
        };
        let root = profile.root.as_ref().map(|root| observed.visit(root).1);
        let Observed {
            records, counts, ..
        } = observed;
        let mut maximum: Option<f64> = None;
        let mut matched = 0;
        let mut zero_actual = 0;
        let mut violations = 0;
        let mut by_node = HashMap::new();
        for (key, id, node) in &records {
            let root = root == Some(*id);
            let unique = counts.get(key) == Some(&1);
            let logical = self
                .estimates
                .get(key)
                .copied()
                .flatten()
                .filter(|_| unique);
            let repeated = if profile.exchange_profiles.is_empty()
                && let K::Scan { table_name } = &node.kind
                && let Some(spec) = pruning.spec(*id)
                && spec.table_name == *table_name
            {
                self.repeated_scans.get(spec)
            } else {
                None
            };
            let estimate = if root {
                self.result_rows
            } else {
                logical.or_else(|| repeated.and_then(|(rows, _)| *rows))
            };
            let actual = node.metrics.rows_out;
            zero_actual += usize::from(actual == 0);
            if let Some(point) = estimate.and_then(Estimate::point) {
                let error = q_error(point, actual as f64);
                matched += 1;
                maximum = Some(maximum.map_or(error, |m| m.max(error)));
            }
            if let Some((upper, _)) = estimate.and_then(Estimate::certificate) {
                violations += usize::from(u128::from(actual) > upper as u128);
            }
            let detail = logical
                .and_then(|_| self.details.get(key))
                .map(String::as_str)
                .or_else(|| {
                    repeated
                        .map(|(_, detail)| detail.as_str())
                        .filter(|d| !d.is_empty())
                });
            let files = match &node.kind {
                ProfileOperatorKind::Scan { table_name } => pruning.for_profile(*id, table_name),
                _ => None,
            };
            by_node.insert(*id, (estimate, detail, files));
        }
        (
            CardinalitySummary {
                max_q_error: maximum,
                matched,
                operators: records.len(),
                zero_actual,
                bound_violations: violations,
            },
            by_node,
        )
    }
}

struct Observed<'a, 'd> {
    numbering: super::position::Numbering,
    stages: &'a HashMap<u64, ExecutionProfileNode>,
    visited: HashMap<u64, usize>,
    domains: &'d mut HashMap<Key, usize>,
    pushed_filters: &'d HashSet<Key>,
    records: Vec<(Key, PlanId, &'a ExecutionProfileNode)>,
    counts: HashMap<Key, usize>,
}

impl<'a> Observed<'a, '_> {
    #[stacksafe::stacksafe]
    fn visit(&mut self, node: &'a ExecutionProfileNode) -> (usize, PlanId) {
        let id = self.numbering.identify(node);
        let mut children: Vec<_> = node.children.iter().map(|c| self.visit(c).0).collect();
        if let K::ExchangeSource { exchange_id } = node.kind {
            if let Some(&domain) = self.visited.get(&exchange_id) {
                children.push(domain);
            } else if let Some(stage) = self.stages.get(&exchange_id) {
                self.visited.insert(exchange_id, 0);
                let domain = self.visit(stage).0;
                self.visited.insert(exchange_id, domain);
                children.push(domain);
            }
        }
        let kind = match &node.kind {
            K::MaterializeCte { id } | K::CteScan { id } => {
                children.clear();
                K::CteScan { id: *id }
            }
            K::HashAgg(ProfileHashAggMode::Final) => K::HashAgg(ProfileHashAggMode::Single),
            k => k.clone(),
        };
        if matches!(kind, K::HashJoin) {
            children.sort_unstable();
        }
        let key = (kind, children);
        let domain = if self.pushed_filters.contains(&key) {
            key.1[0]
        } else {
            output_domain(self.domains, &key)
        };
        *self.counts.entry(key.clone()).or_default() += 1;
        self.records.push((key, id, node));
        (domain, id)
    }
}

pub fn q_error(estimate: f64, actual: f64) -> f64 {
    let (estimate, actual) = (estimate.max(1.), actual.max(1.));
    estimate.max(actual) / estimate.min(actual)
}
