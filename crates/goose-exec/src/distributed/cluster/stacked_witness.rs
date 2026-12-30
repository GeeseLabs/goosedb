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

//! Single-scan fusion for stacked distributed witness semi/anti joins.
//!
//! When two adjacent `LeftSemi` / `LeftAnti` hash joins share the same equality join key,
//! hash partitioning, and underlying witness table (e.g., an unfiltered `EXISTS` stacked above
//! a conditionally filtered `NOT EXISTS` over the same fact table), single-node execution runs
//! them as two sequential witness joins. Without distributed fusion, the stage DAG cuts an
//! intermediate exchange between the two joins, scans the witness table twice, and can
//! shuffle unaggregated raw witness rows when the candidate side exceeds the per-stage summary cap.
//!
//! This module fuses both witness branches into one partial-to-final extremum aggregate stage:
//! - Producer stage emits the co-partitioned candidate rows once and publishes equality key
//!   membership into the single fused witness scan.
//! - Witness stage scans the table once, evaluates any conditional predicate once via `CASE`, and
//!   aggregates `(MIN, MAX)` per join key locally before hashing to the consumer stage.
//! - Consumer stage merges the global `(MIN, MAX)` extrema (`HashAgg::Final`), probes candidates
//!   against the unique extrema table (`Inner` if either branch is `LeftSemi`, `Left` if both are
//!   `LeftAnti`), applies the exact 3-valued SQL extremum filter, and projects the original schema.

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::next_column_id;

use crate::HashAggMode;
use crate::distributed::DistributedError;
use crate::distributed::cluster::TcpExecEnv;
use crate::distributed::cluster::join_filter;
use crate::distributed::cluster::stage_join;
use crate::planner::BuildSide;
use crate::planner::PhysicalPlan;
use crate::planner::WitnessSpec;

pub(crate) struct StackedWitnessRewrite {
    pub candidate_plan: PhysicalPlan,
    pub candidate_partition: Option<Partitioning>,
    pub candidate_key_slot: u32,
    pub witness_exchange: PhysicalPlan,
    pub witness_scan_key_col: usize,
    pub finish: StackedWitnessConsumer,
}

pub(crate) struct StackedWitnessConsumer {
    cand_schema: Schema,
    cand_key_slot: usize,
    partial_key_field: Field,
    aggr_exprs: Vec<Expr>,
    final_schema: Schema,
    join_type: JoinType,
    filter_pred: Expr,
    combined_projection: Option<Vec<usize>>,
    outer_schema: Schema,
}

impl StackedWitnessConsumer {
    pub(crate) fn build(
        self,
        candidate_source: PhysicalPlan,
        witness_source: PhysicalPlan,
    ) -> PhysicalPlan {
        let final_agg = PhysicalPlan::HashAgg {
            input: Box::new(witness_source),
            group_exprs: vec![col_ref(&self.partial_key_field)],
            aggr_exprs: self.aggr_exprs,
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Final,
            schema: self.final_schema.clone(),
        };
        let mut join_fields = self.cand_schema.fields.to_vec();
        for f in &self.final_schema.fields {
            let mut f = f.clone();
            if self.join_type == JoinType::Left {
                f.nullable = true;
            }
            join_fields.push(f);
        }
        let join_schema = Schema::new(join_fields);
        let join = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(candidate_source),
            right: Box::new(final_agg),
            join_type: self.join_type,
            on: vec![(
                col_ref(self.cand_schema.field(self.cand_key_slot)),
                col_ref(self.final_schema.field(0)),
            )],
            null_equals_null: vec![false],
            filter: None,
            schema: join_schema,
            output_projection: None,
        };
        let filtered = PhysicalPlan::Filter {
            input: Box::new(join),
            predicate: self.filter_pred,
        };
        let proj_exprs: Vec<Expr> = match self.combined_projection {
            Some(cols) => cols
                .into_iter()
                .map(|i| col_ref(self.cand_schema.field(i)))
                .collect(),
            None => self.cand_schema.fields.iter().map(col_ref).collect(),
        };
        PhysicalPlan::Project {
            input: Box::new(filtered),
            exprs: proj_exprs,
            schema: self.outer_schema,
        }
    }
}

/// Returns the compile-time `scan_id` of the single `PhysicalPlan::Scan` inside a fused witness
/// stage so `stage_dag` can attach a `FilterEdge` from the candidate stage before emitting it.
pub(crate) fn find_scan_id(plan: &PhysicalPlan) -> Option<usize> {
    let mut found = None;
    plan.visit(&mut |p| {
        if found.is_none()
            && let PhysicalPlan::Scan { spec } = p
        {
            found = Some(stage_join::scan_id(spec));
        }
    });
    found
}

#[derive(Clone, Copy)]
struct BranchSpec {
    left_value: usize,
    comparison: BinaryOp,
    is_semi: bool,
}

struct WitnessScanInfo<'a> {
    spec: &'a TableScanSpec,
    key_col: usize,
    val_col: usize,
    residual_filter: Option<Expr>,
    predicates: Vec<Expr>,
}

fn is_safe_expr(e: &Expr, schema: &Schema) -> bool {
    goose_function::expr_is_infallible(e, Some(schema))
        && !e.any_expr(&mut |n| matches!(n, Expr::Try(_)))
}

fn extract_witness_scan<'a>(
    mut plan: &'a PhysicalPlan,
    mut key_slot: usize,
    mut val_slot: usize,
) -> Option<WitnessScanInfo<'a>> {
    let mut predicates = Vec::new();
    let mut residual_filter = None;
    if let PhysicalPlan::Project { input, exprs, .. } = plan {
        let input_schema = input.schema();
        if !exprs.iter().all(|e| is_safe_expr(e, &input_schema)) {
            return None;
        }
        key_slot = goose_ir::properties::column_slot(exprs.get(key_slot)?, &input_schema)?;
        val_slot = goose_ir::properties::column_slot(exprs.get(val_slot)?, &input_schema)?;
        plan = input;
    }
    if let PhysicalPlan::Filter { input, predicate } = plan {
        let input_schema = input.schema();
        if !is_safe_expr(predicate, &input_schema) {
            return None;
        }
        residual_filter = Some(predicate.clone());
        predicates.push(predicate.clone());
        plan = input;
    }
    let PhysicalPlan::Scan { spec } = plan else {
        return None;
    };
    if spec.limit.is_some() || !spec.key_sets.is_empty() {
        return None;
    }
    for f in &spec.filters {
        if !is_safe_expr(f, &spec.schema) {
            return None;
        }
        if !predicates.contains(f) {
            predicates.push(f.clone());
        }
    }
    let map_proj = |slot: usize| -> Option<usize> {
        match &spec.projection {
            Some(proj) => proj.get(slot).copied(),
            None => (slot < spec.schema.len()).then_some(slot),
        }
    };
    let key_col = map_proj(key_slot)?;
    let val_col = map_proj(val_slot)?;
    Some(WitnessScanInfo {
        spec,
        key_col,
        val_col,
        residual_filter,
        predicates,
    })
}

fn hash_exchange_width_and_input(
    plan: &PhysicalPlan,
    expected_key_slot: usize,
) -> Option<(usize, &PhysicalPlan)> {
    let PhysicalPlan::Exchange {
        input,
        partitioning: Partitioning::Hash(keys, width),
    } = plan
    else {
        return None;
    };
    if *width <= 1 || keys.len() != 1 || !keys[0].is_infallible() {
        return None;
    }
    let schema = input.schema();
    if goose_ir::properties::column_slot(&keys[0], &schema) != Some(expected_key_slot) {
        return None;
    }
    Some((*width, input.as_ref()))
}

fn candidate_hash_partition(
    candidate: &PhysicalPlan,
    cand_schema: &Schema,
    left_key: usize,
    peer_width: usize,
) -> Option<Option<Partitioning>> {
    if let PhysicalPlan::Exchange {
        partitioning: Partitioning::Hash(keys, width),
        ..
    } = candidate
    {
        return (*width == peer_width
            && keys.len() == 1
            && keys[0].is_infallible()
            && goose_ir::properties::column_slot(&keys[0], cand_schema) == Some(left_key))
        .then_some(None);
    }
    let part = crate::planner::hash_partitioning(candidate)?;
    let Partitioning::Hash(keys, width) = &part else {
        return None;
    };
    (*width == peer_width
        && keys.len() == 1
        && keys[0].is_infallible()
        && goose_ir::properties::column_slot(&keys[0], cand_schema) == Some(left_key))
    .then_some(Some(part))
}

fn needs_min(cmp: BinaryOp) -> bool {
    matches!(cmp, BinaryOp::NotEq | BinaryOp::Gt | BinaryOp::GtEq)
}

fn needs_max(cmp: BinaryOp) -> bool {
    matches!(cmp, BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq)
}

/// Builds the exact SQL 3-valued filter predicate for one witness branch from `(min_field,
/// max_field)`.
fn build_branch_predicate(
    left_val: &Field,
    min_field: Option<&Field>,
    max_field: Option<&Field>,
    cmp: BinaryOp,
    is_semi: bool,
) -> Expr {
    let lv = col_ref(left_val);
    if is_semi {
        match cmp {
            BinaryOp::NotEq => {
                let lo = col_ref(min_field.expect("NotEq requires min"));
                let hi = col_ref(max_field.expect("NotEq requires max"));
                binary(
                    binary(lv.clone(), BinaryOp::NotEq, lo),
                    BinaryOp::Or,
                    binary(lv, BinaryOp::NotEq, hi),
                )
            }
            BinaryOp::Lt => binary(
                lv,
                BinaryOp::Lt,
                col_ref(max_field.expect("Lt requires max")),
            ),
            BinaryOp::LtEq => binary(
                lv,
                BinaryOp::LtEq,
                col_ref(max_field.expect("LtEq requires max")),
            ),
            BinaryOp::Gt => binary(
                lv,
                BinaryOp::Gt,
                col_ref(min_field.expect("Gt requires min")),
            ),
            BinaryOp::GtEq => binary(
                lv,
                BinaryOp::GtEq,
                col_ref(min_field.expect("GtEq requires min")),
            ),
            other => unreachable!("unsupported witness comparison {other:?}"),
        }
    } else {
        // LeftAnti keeps a row iff no matching right row satisfies `lv <cmp> rv`, which holds when
        // `lv IS NULL`, no non-null right witness exists (`extremum IS NULL`), or every right
        // witness violates `<cmp>`.
        let (ext_is_null, all_violate) = match cmp {
            BinaryOp::NotEq => {
                let lo = col_ref(min_field.expect("NotEq requires min"));
                let hi = col_ref(max_field.expect("NotEq requires max"));
                (
                    Expr::IsNull(Box::new(lo.clone())),
                    binary(
                        binary(lv.clone(), BinaryOp::Eq, lo),
                        BinaryOp::And,
                        binary(lv.clone(), BinaryOp::Eq, hi),
                    ),
                )
            }
            BinaryOp::Lt => {
                let hi = col_ref(max_field.expect("Lt requires max"));
                (
                    Expr::IsNull(Box::new(hi.clone())),
                    binary(lv.clone(), BinaryOp::GtEq, hi),
                )
            }
            BinaryOp::LtEq => {
                let hi = col_ref(max_field.expect("LtEq requires max"));
                (
                    Expr::IsNull(Box::new(hi.clone())),
                    binary(lv.clone(), BinaryOp::Gt, hi),
                )
            }
            BinaryOp::Gt => {
                let lo = col_ref(min_field.expect("Gt requires min"));
                (
                    Expr::IsNull(Box::new(lo.clone())),
                    binary(lv.clone(), BinaryOp::LtEq, lo),
                )
            }
            BinaryOp::GtEq => {
                let lo = col_ref(min_field.expect("GtEq requires min"));
                (
                    Expr::IsNull(Box::new(lo.clone())),
                    binary(lv.clone(), BinaryOp::Lt, lo),
                )
            }
            other => unreachable!("unsupported witness comparison {other:?}"),
        };
        let keep_non_null = binary(ext_is_null, BinaryOp::Or, all_violate);
        if left_val.nullable {
            binary(Expr::IsNull(Box::new(lv)), BinaryOp::Or, keep_non_null)
        } else {
            keep_non_null
        }
    }
}

/// Attempts to fuse two stacked distributed `LeftSemi` / `LeftAnti` witness joins sharing the
/// same join key, hash partitioning, and underlying witness table into a single witness scan.
///
/// Leaves `node` completely untouched when returning `Ok(None)`.
pub(crate) fn try_match_stacked_witness(
    node: &mut PhysicalPlan,
    env: &TcpExecEnv<'_>,
) -> Result<Option<StackedWitnessRewrite>, DistributedError> {
    let catalog = env.stages.catalog;

    // Phase 1: Pure read-only validation and plan extraction.
    let (
        candidate_partition,
        cand_schema,
        cand_key_slot,
        outer_schema,
        combined_projection,
        peer_width,
        witness_scan_key_col,
        fused_scan,
        fused_right_key,
        unfiltered_val,
        filtered_val,
        cond_pred,
        branch0,
        branch1,
    ) = {
        let PhysicalPlan::HashJoin {
            left: outer_left,
            right: outer_right,
            join_type: outer_join_type,
            output_projection: outer_proj,
            schema: outer_schema,
            ..
        } = &*node
        else {
            return Ok(None);
        };
        let PhysicalPlan::HashJoin {
            left: inner_left,
            right: inner_right,
            join_type: inner_join_type,
            output_projection: inner_proj,
            ..
        } = outer_left.as_ref()
        else {
            return Ok(None);
        };
        if !matches!(inner_join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            || !matches!(outer_join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        {
            return Ok(None);
        }
        let Some(outer_spec) = WitnessSpec::sharded(node, catalog) else {
            return Ok(None);
        };
        let Some(inner_spec) = WitnessSpec::sharded(outer_left.as_ref(), catalog) else {
            return Ok(None);
        };
        let Some((outer_width, outer_right_in)) =
            hash_exchange_width_and_input(outer_right.as_ref(), outer_spec.right_key)
        else {
            return Ok(None);
        };
        let Some((inner_width, inner_right_in)) =
            hash_exchange_width_and_input(inner_right.as_ref(), inner_spec.right_key)
        else {
            return Ok(None);
        };
        if outer_width != inner_width {
            return Ok(None);
        }
        let peer_width = outer_width;

        let map_through_inner = |slot: usize| -> Option<usize> {
            match inner_proj {
                Some((l_cols, _)) => l_cols.get(slot).copied(),
                None => Some(slot),
            }
        };
        let Some(outer_left_key) = map_through_inner(outer_spec.left_key) else {
            return Ok(None);
        };
        let Some(outer_left_value) = map_through_inner(outer_spec.left_value) else {
            return Ok(None);
        };
        if outer_left_key != inner_spec.left_key {
            return Ok(None);
        }

        let cand_schema = inner_left.schema();
        let combined_projection = match (inner_proj, outer_proj) {
            (None, None) => None,
            (Some((il, _)), None) => Some(il.clone()),
            (None, Some((ol, _))) => Some(ol.clone()),
            (Some((il, _)), Some((ol, _))) => {
                let Some(mapped) = ol.iter().map(|&i| il.get(i).copied()).collect() else {
                    return Ok(None);
                };
                Some(mapped)
            }
        };
        let mapped_cols: Vec<usize> = combined_projection
            .clone()
            .unwrap_or_else(|| (0..cand_schema.len()).collect());
        if mapped_cols.len() != outer_schema.len()
            || !mapped_cols.iter().enumerate().all(|(out_i, &cand_i)| {
                cand_i < cand_schema.len()
                    && cand_schema.field(cand_i).data_type == outer_schema.field(out_i).data_type
            })
        {
            return Ok(None);
        }

        let Some(candidate_partition) = candidate_hash_partition(
            inner_left.as_ref(),
            &cand_schema,
            inner_spec.left_key,
            peer_width,
        ) else {
            return Ok(None);
        };

        let Some(cand_rows) =
            crate::planner::cardinality::estimated_filter_rows(inner_left.as_ref(), catalog)
        else {
            return Ok(None);
        };
        let prior = join_filter::committed_scan_rows(inner_left.as_ref(), catalog);
        let effective_cand_rows = cand_rows.min(prior.unwrap_or(f64::INFINITY));
        let witness_rows = inner_spec.witness_rows.max(outer_spec.witness_rows) as f64;
        if !crate::planner::build_side::small_preserved(effective_cand_rows, witness_rows) {
            return Ok(None);
        }

        let Some(inner_scan) =
            extract_witness_scan(inner_right_in, inner_spec.right_key, inner_spec.right_value)
        else {
            return Ok(None);
        };
        let Some(outer_scan) =
            extract_witness_scan(outer_right_in, outer_spec.right_key, outer_spec.right_value)
        else {
            return Ok(None);
        };
        let same_table_layout = inner_scan.spec.table_name == outer_scan.spec.table_name
            && inner_scan.spec.schema.len() == outer_scan.spec.schema.len()
            && inner_scan
                .spec
                .schema
                .fields
                .iter()
                .zip(&outer_scan.spec.schema.fields)
                .all(|(a, b)| a.name == b.name && a.data_type == b.data_type);
        if !same_table_layout || inner_scan.key_col != outer_scan.key_col {
            return Ok(None);
        }

        // Branch 0 = unfiltered (or shared-filter) witness; Branch 1 = conditionally filtered
        // witness.
        let (
            base_spec,
            shared_filters,
            shared_residual,
            cond_preds,
            unfiltered_val_col,
            filtered_val_col,
            branch0,
            branch1,
        ) = if outer_scan.predicates.is_empty() {
            (
                inner_scan.spec,
                Vec::new(),
                None,
                inner_scan.predicates,
                outer_scan.val_col,
                inner_scan.val_col,
                BranchSpec {
                    left_value: outer_left_value,
                    comparison: outer_spec.comparison,
                    is_semi: *outer_join_type == JoinType::LeftSemi,
                },
                BranchSpec {
                    left_value: inner_spec.left_value,
                    comparison: inner_spec.comparison,
                    is_semi: *inner_join_type == JoinType::LeftSemi,
                },
            )
        } else if inner_scan.predicates.is_empty() {
            (
                outer_scan.spec,
                Vec::new(),
                None,
                outer_scan.predicates,
                inner_scan.val_col,
                outer_scan.val_col,
                BranchSpec {
                    left_value: inner_spec.left_value,
                    comparison: inner_spec.comparison,
                    is_semi: *inner_join_type == JoinType::LeftSemi,
                },
                BranchSpec {
                    left_value: outer_left_value,
                    comparison: outer_spec.comparison,
                    is_semi: *outer_join_type == JoinType::LeftSemi,
                },
            )
        } else if inner_scan.predicates == outer_scan.predicates
            && inner_scan.spec.filters == outer_scan.spec.filters
            && inner_scan.residual_filter == outer_scan.residual_filter
        {
            (
                inner_scan.spec,
                inner_scan.spec.filters.clone(),
                inner_scan.residual_filter,
                Vec::new(),
                inner_scan.val_col,
                outer_scan.val_col,
                BranchSpec {
                    left_value: inner_spec.left_value,
                    comparison: inner_spec.comparison,
                    is_semi: *inner_join_type == JoinType::LeftSemi,
                },
                BranchSpec {
                    left_value: outer_left_value,
                    comparison: outer_spec.comparison,
                    is_semi: *outer_join_type == JoinType::LeftSemi,
                },
            )
        } else {
            return Ok(None);
        };

        let mut proj_cols = vec![inner_scan.key_col, unfiltered_val_col, filtered_val_col];
        let mut all_resolved = true;
        for pred in cond_preds.iter().chain(shared_residual.iter()) {
            let _ = pred.any_expr(&mut |n| {
                if let Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } = n
                {
                    if let Some(slot) =
                        base_spec
                            .schema
                            .resolve_column(*id, qualifier.as_deref(), name)
                    {
                        proj_cols.push(slot);
                    } else {
                        all_resolved = false;
                    }
                }
                false
            });
        }
        if !all_resolved {
            return Ok(None);
        }
        proj_cols.sort_unstable();
        proj_cols.dedup();
        let Ok(fused_right_key) = proj_cols.binary_search(&inner_scan.key_col) else {
            return Ok(None);
        };
        let Ok(unfiltered_val) = proj_cols.binary_search(&unfiltered_val_col) else {
            return Ok(None);
        };
        let Ok(filtered_val) = proj_cols.binary_search(&filtered_val_col) else {
            return Ok(None);
        };

        let mut fused_table_spec = base_spec.clone();
        fused_table_spec.projection = Some(proj_cols);
        fused_table_spec.filters = shared_filters;
        fused_table_spec.key_sets.clear();
        fused_table_spec.limit = None;
        let cond_pred = cond_preds.into_iter().reduce(Expr::and);
        let mut fused_scan = PhysicalPlan::Scan {
            spec: fused_table_spec,
        };
        if let Some(predicate) = shared_residual {
            fused_scan = PhysicalPlan::Filter {
                input: Box::new(fused_scan),
                predicate,
            };
        }

        (
            candidate_partition,
            cand_schema,
            inner_spec.left_key,
            outer_schema.clone(),
            combined_projection,
            peer_width,
            inner_scan.key_col,
            fused_scan,
            fused_right_key,
            unfiltered_val,
            filtered_val,
            cond_pred,
            branch0,
            branch1,
        )
    };

    let Ok(candidate_key_slot) = u32::try_from(cand_key_slot) else {
        return Ok(None);
    };

    // Phase 2: Construct fused witness partial-agg exchange and consumer final-agg + join + filter.
    let fused_schema = fused_scan.schema();
    let key_src = fused_schema.field(fused_right_key);
    let val0_src = fused_schema.field(unfiltered_val);
    let val1_src = fused_schema.field(filtered_val);

    let key_field = Field::new("__witness_key", key_src.data_type.clone(), key_src.nullable)
        .with_id(next_column_id());
    let val0_field = Field::new(
        "__witness_val0",
        val0_src.data_type.clone(),
        val0_src.nullable,
    )
    .with_id(next_column_id());

    let mut proj_exprs = vec![col_ref(key_src), col_ref(val0_src)];
    let mut proj_fields = vec![key_field.clone(), val0_field.clone()];

    let share_val_col = cond_pred.is_none() && filtered_val == unfiltered_val;
    let val1_field = if share_val_col {
        val0_field.clone()
    } else {
        let expr = match cond_pred {
            Some(pred) => Expr::Case {
                operand: None,
                when_then: vec![(pred, col_ref(val1_src))],
                else_expr: None,
                data_type: val1_src.data_type.clone(),
            },
            None => col_ref(val1_src),
        };
        let field = Field::new("__witness_val1", val1_src.data_type.clone(), true)
            .with_id(next_column_id());
        proj_exprs.push(expr);
        proj_fields.push(field.clone());
        field
    };

    let witness_proj = PhysicalPlan::Project {
        input: Box::new(fused_scan),
        exprs: proj_exprs,
        schema: Schema::new(proj_fields),
    };

    let mut aggr_exprs: Vec<Expr> = Vec::new();
    let mut final_fields: Vec<Field> = vec![
        Field::new(
            "__witness_final_key",
            key_field.data_type.clone(),
            key_field.nullable,
        )
        .with_id(next_column_id()),
    ];

    let mut add_ext = |func: goose_ir::AggFunc, val_field: &Field, tag: &str| -> Field {
        let expr = Expr::Aggregate {
            func,
            args: vec![col_ref(val_field)],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            order_by: vec![],
            data_type: val_field.data_type.clone(),
        };
        if let Some(pos) = aggr_exprs.iter().position(|e| e == &expr) {
            return final_fields[pos + 1].clone();
        }
        let f = Field::new(
            format!("__witness_{tag}_{}", aggr_exprs.len()),
            val_field.data_type.clone(),
            true,
        )
        .with_id(next_column_id());
        aggr_exprs.push(expr);
        final_fields.push(f.clone());
        f
    };

    let min0 =
        needs_min(branch0.comparison).then(|| add_ext(goose_ir::AggFunc::Min, &val0_field, "min0"));
    let max0 =
        needs_max(branch0.comparison).then(|| add_ext(goose_ir::AggFunc::Max, &val0_field, "max0"));
    let min1 =
        needs_min(branch1.comparison).then(|| add_ext(goose_ir::AggFunc::Min, &val1_field, "min1"));
    let max1 =
        needs_max(branch1.comparison).then(|| add_ext(goose_ir::AggFunc::Max, &val1_field, "max1"));

    let (partial_plan, _) = crate::planner::aggregate::partial(
        witness_proj,
        vec![col_ref(&key_field)],
        &aggr_exprs,
        Some(&cand_schema),
    )
    .map_err(|e| DistributedError::new(e.code, e.message.clone()))?;
    let partial_key_field = partial_plan.schema().field(0).clone();
    let witness_exchange = PhysicalPlan::Exchange {
        input: Box::new(partial_plan),
        partitioning: Partitioning::Hash(vec![col_ref(&partial_key_field)], peer_width),
    };

    let pred0 = build_branch_predicate(
        cand_schema.field(branch0.left_value),
        min0.as_ref(),
        max0.as_ref(),
        branch0.comparison,
        branch0.is_semi,
    );
    let pred1 = build_branch_predicate(
        cand_schema.field(branch1.left_value),
        min1.as_ref(),
        max1.as_ref(),
        branch1.comparison,
        branch1.is_semi,
    );
    let filter_pred = binary(pred0, BinaryOp::And, pred1);
    let join_type = if branch0.is_semi || branch1.is_semi {
        JoinType::Inner
    } else {
        JoinType::Left
    };

    // Move `inner.left` out of `node` only after all fallible work succeeded.
    let PhysicalPlan::HashJoin {
        left: outer_left, ..
    } = node
    else {
        unreachable!()
    };
    let PhysicalPlan::HashJoin {
        left: inner_left, ..
    } = outer_left.as_mut()
    else {
        unreachable!()
    };
    let candidate_plan = inner_left.take();

    Ok(Some(StackedWitnessRewrite {
        candidate_plan,
        candidate_partition,
        candidate_key_slot,
        witness_exchange,
        witness_scan_key_col,
        finish: StackedWitnessConsumer {
            cand_schema,
            cand_key_slot,
            partial_key_field,
            aggr_exprs,
            final_schema: Schema::new(final_fields),
            join_type,
            filter_pred,
            combined_projection,
            outer_schema,
        },
    }))
}
