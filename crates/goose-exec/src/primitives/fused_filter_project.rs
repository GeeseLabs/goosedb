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

//! Late-fused `Filter+ -> Project` single-pass 64-lane register-tile operator.
//!
//! Installed in [`crate::engine::pipeline::stage`] after `variant_projection` so upstream
//! planning passes (`grouping/*`, `FusedAggPlan`, `variant_projection`) continue observing
//! unmodified `Filter`/`Project` steps. Evaluates consecutive `Filter+ -> Project` steps inside one
//! [`LaneProgram`], computing projected expressions only on surviving lanes and compacting them
//! directly into dense output vectors while restoring the exact `FilterExec -> ... -> ProjectExec`
//! profile tree.

use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::ProfileOperatorKind as Kind;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::filter::FilterOp;
use crate::operators::project::ProjectOp;
use crate::primitives::compact::compact_tile_mask;
use crate::primitives::compact::decode_mask_lanes;
use crate::primitives::lane_ir::FilterCounts;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::eval_tile;
use crate::primitives::lane_ir::eval_tile_masked;
use crate::primitives::lane_ir::operators::KeptIndicesBuf;
use crate::primitives::lane_ir::operators::LaneMaterializer;
use crate::primitives::lane_ir::operators::LaneOutSpec;
use crate::primitives::lane_ir::operators::UsedFieldSpec;
use crate::primitives::lane_ir::operators::collect_used_field_specs;
use crate::primitives::lane_ir::operators::initial_lane_cap;
use crate::primitives::lane_ir::operators::lane_output_est_bytes;
use crate::primitives::lane_ir::operators::matches_used_fields;
use crate::primitives::lane_ir::operators::supports_lane_materialization;
use crate::primitives::lane_ir::operators::with_lane_regs;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::pipeline::pipeline_source_schema;
use crate::primitives::pipeline::primitives_enabled_for_host;
use crate::primitives::span::HostBatchView;

#[derive(Clone, Debug)]
enum FusedProjectSlot {
    PassThrough(usize),
    Constant(ScalarValue),
    LaneOut(usize),
    Fallback(usize),
}

/// Fused single-pass `Filter+ -> Project` operator.
pub struct FusedFilterProjectOp {
    input_schema: Arc<Schema>,
    used_fields: Vec<UsedFieldSpec>,
    /// Preserves `CompiledFilter`'s `O(dict_size)` fast path when the filter chain is a simple
    /// single-column predicate over a dictionary-encoded column.
    simple_single_dict_filter_col: Option<usize>,
    /// Preserves `CompiledProgram`'s dictionary fast path when the full program is a tiny
    /// single-output arithmetic chain over a dictionary-encoded column.
    simple_single_dict_proj_cols: Option<Vec<usize>>,
    program: LaneProgram,
    lane_outputs: Vec<LaneOutSpec>,
    slots: Vec<FusedProjectSlot>,
    need_kept_indices: bool,
    fallback_program: Option<CompiledProgram>,
    compaction_threshold: f64,
    output_schema: Arc<Schema>,
    filters: Vec<(FilterOp, String)>,
    project: ProjectOp,
    project_name: String,
    host: Arc<goose_ir::GlobalContext>,
}

type UnfusedParts = (Vec<(FilterOp, String)>, ProjectOp, String);

impl FusedFilterProjectOp {
    /// Attempts to compile a non-empty `Filter+` run followed by one `Project` into a single
    /// `LaneProgram`. Returns `Err((filters, project, project_name))` unchanged if any filter
    /// predicate cannot be lowered or primitives are disabled.
    pub(crate) fn try_compile(
        input_schema: Arc<Schema>,
        filters: Vec<(FilterOp, String)>,
        project: ProjectOp,
        project_name: String,
        host: Arc<goose_ir::GlobalContext>,
    ) -> Result<Box<Self>, Box<UnfusedParts>> {
        if !primitives_enabled_for_host(&host)
            || filters.is_empty()
            || project.exprs.iter().any(goose_ir::Expr::contains_external)
            || filters
                .iter()
                .any(|(op, _)| op.predicate.contains_external())
            || project.exprs.len() != project.output_schema.fields.len()
        {
            return Err(Box::new((filters, project, project_name)));
        }

        let mut lowerer = LaneLowerer::new(&input_schema);
        for (filter_op, _) in &filters {
            if lowerer
                .lower_filter(&filter_op.predicate, &input_schema)
                .is_none()
            {
                return Err(Box::new((filters, project, project_name)));
            }
        }
        let filter_prog = lowerer.clone().finish();
        if filter_prog.insts.is_empty() {
            return Err(Box::new((filters, project, project_name)));
        }
        let filter_used_cols: Vec<usize> = filter_prog
            .used_cols
            .iter()
            .enumerate()
            .filter_map(|(i, &u)| u.then_some(i))
            .collect();
        let simple_single_dict_filter_col = (filter_used_cols.len() == 1
            && filter_prog.insts.len() <= 5)
            .then(|| filter_used_cols[0]);

        let mut slots = Vec::with_capacity(project.exprs.len());
        let mut lane_outputs = Vec::new();
        let mut fallback_exprs = Vec::new();
        let mut checked_cols = vec![false; input_schema.len()];

        for (i, expr) in project.exprs.iter().enumerate() {
            let out_dt = &project.output_schema.field(i).data_type;
            if let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
                && let Some(col_idx) = input_schema.resolve_column(*id, qualifier.as_deref(), name)
                && input_schema.field(col_idx).data_type == *out_dt
            {
                checked_cols[col_idx] = true;
                slots.push(FusedProjectSlot::PassThrough(col_idx));
                continue;
            }
            if let Expr::Literal(sv) = expr {
                if sv.is_null() {
                    slots.push(FusedProjectSlot::Constant(ScalarValue::Null(
                        out_dt.clone(),
                    )));
                    continue;
                }
                if sv.data_type() == *out_dt {
                    slots.push(FusedProjectSlot::Constant(sv.clone()));
                    continue;
                }
            }
            let checkpoint = lowerer.clone();
            if supports_lane_materialization(out_dt)
                && let Some(val) = lowerer.lower_expr(expr, &input_schema)
                && val.data_type == *out_dt
            {
                let idx = lane_outputs.len();
                lane_outputs.push(LaneOutSpec {
                    reg: val.reg,
                    data_type: out_dt.clone(),
                });
                slots.push(FusedProjectSlot::LaneOut(idx));
            } else {
                lowerer = checkpoint;
                let fb_idx = fallback_exprs.len();
                fallback_exprs.push(expr.clone());
                slots.push(FusedProjectSlot::Fallback(fb_idx));
            }
        }

        let program = lowerer.finish();
        for (idx, &used) in program.used_cols.iter().enumerate() {
            if used {
                checked_cols[idx] = true;
            }
        }
        let fallback_program = if fallback_exprs.is_empty() {
            None
        } else {
            checked_cols.fill(true);
            match ExprCompiler::compile_arc(&fallback_exprs, Arc::clone(&input_schema), None) {
                Ok(prog) => Some(prog),
                Err(_) => return Err(Box::new((filters, project, project_name))),
            }
        };

        let used_fields = collect_used_field_specs(&input_schema, &checked_cols);
        let program_used_cols: Vec<usize> = program
            .used_cols
            .iter()
            .enumerate()
            .filter_map(|(i, &u)| u.then_some(i))
            .collect();
        let simple_single_dict_proj_cols =
            (lane_outputs.len() == 1 && program.insts.len() <= 5).then_some(program_used_cols);
        let need_kept_indices = lane_outputs.is_empty()
            || fallback_program.is_some()
            || slots
                .iter()
                .any(|s| matches!(s, FusedProjectSlot::PassThrough(_)));
        let compaction_threshold = filters
            .iter()
            .map(|(f, _)| f.compaction_threshold)
            .fold(0.0f64, f64::max);
        let output_schema = Arc::clone(&project.output_schema);

        Ok(Box::new(Self {
            input_schema,
            used_fields,
            simple_single_dict_filter_col,
            simple_single_dict_proj_cols,
            program,
            lane_outputs,
            slots,
            need_kept_indices,
            fallback_program,
            compaction_threshold,
            output_schema,
            filters,
            project,
            project_name,
            host,
        }))
    }

    #[inline]
    pub(crate) fn metrics(&self) -> &OperatorMetrics {
        &self.project.metrics
    }

    #[inline]
    pub(crate) fn output_schema(&self) -> &Arc<Schema> {
        &self.output_schema
    }

    pub(crate) fn profile_node(&self, mut child: ExecutionProfileNode) -> ExecutionProfileNode {
        for (filter_op, name) in &self.filters {
            child = ExecutionProfileNode {
                kind: Kind::Filter,
                rf_meta: Default::default(),
                operator: name.clone(),
                metrics: filter_op.metrics.snapshot(),
                children: vec![child],
            };
        }
        ExecutionProfileNode {
            kind: Kind::Project,
            rf_meta: Default::default(),
            operator: self.project_name.clone(),
            metrics: self.project.metrics.snapshot(),
            children: vec![child],
        }
    }

    fn replay_original(&self, mut batch: RowVector) -> exn::Result<Option<RowVector>, ExecError> {
        for (filter_op, _) in &self.filters {
            match filter_op.process(batch)? {
                Some(next) => batch = next,
                None => return Ok(None),
            }
        }
        self.project.process(batch).map(Some)
    }

    fn record_fused_metrics(
        &self,
        mut in_rows: u64,
        counts: FilterCounts<'_>,
        kept_rows: u64,
        out_bytes: Option<u64>,
        wall_ns: u64,
    ) {
        for ((filter_op, _), rows) in self.filters.iter().zip(counts.into_outputs(kept_rows)) {
            let m = &filter_op.metrics;
            m.add_rows_in(in_rows);
            m.add_batches_in(1);
            if rows == 0 {
                m.add_wall_ns(wall_ns);
                return;
            }
            m.add_rows_out(rows);
            m.add_batches_out(1);
            if let Some(bytes) = out_bytes {
                m.add_output_bytes(bytes);
            }
            in_rows = rows;
        }
        let pm = &self.project.metrics;
        pm.add_rows_in(kept_rows);
        pm.add_batches_in(1);
        pm.add_rows_out(kept_rows);
        pm.add_batches_out(1);
        pm.add_wall_ns(wall_ns);
    }

    pub(crate) fn process(&self, batch: RowVector) -> exn::Result<Option<RowVector>, ExecError> {
        if !matches_used_fields(&self.input_schema, &self.used_fields, &batch) {
            return self.replay_original(batch);
        }

        let global = &self.host;
        let t0_ns = global.monotonic_ns();
        let num_rows = batch.num_rows;
        let in_rows = batch.active_rows();
        let mut counts = self.program.filter_counts();
        if num_rows == 0 || in_rows == 0 {
            let wall_ns = global.monotonic_ns().saturating_sub(t0_ns);
            self.record_fused_metrics(0, counts, 0, None, wall_ns);
            return Ok(None);
        }

        // Preserve single-column dictionary O(dict_size) fast paths.
        if self
            .simple_single_dict_filter_col
            .is_some_and(|c| matches!(batch.columns[c], Vector::Dictionary(_)))
        {
            return self.replay_original(batch);
        }
        if self
            .simple_single_dict_proj_cols
            .as_ref()
            .is_some_and(|cols| {
                cols.iter()
                    .any(|&c| matches!(batch.columns[c], Vector::Dictionary(_)))
            })
        {
            return self.replay_original(batch);
        }

        let dense_sel_bm = batch.selection.as_ref().and_then(|sel| {
            if sel.active_count().saturating_mul(4) >= num_rows {
                sel.bitmap()
            } else {
                None
            }
        });
        let Some(view) = HostBatchView::with_selection(
            &batch,
            Some(&self.program.used_cols),
            batch.selection.as_ref().filter(|_| dense_sel_bm.is_none()),
        ) else {
            return self.replay_original(batch);
        };

        let max_kept = in_rows;
        let max_words = max_kept.div_ceil(64);
        let est_bytes = if self.need_kept_indices {
            max_kept.saturating_mul(size_of::<u32>())
        } else {
            0
        }
        .saturating_add(lane_output_est_bytes(&self.lane_outputs, max_kept));
        let mut scratch = EvalScratchGuard::default();
        if let Err(err) = scratch.try_reserve_total(est_bytes) {
            return Err(ExecError::from_vector(err));
        }

        // Lazily initialize output buffers on the first surviving tile so 0%-survival batches
        // perform zero output allocations.
        let mut mats: Option<Vec<LaneMaterializer>> = None;
        let mut kept_buf = if self.need_kept_indices {
            Some(KeptIndicesBuf::take_sized(max_kept))
        } else {
            None
        };
        let mut kept_rows = 0usize;
        let num_regs = self.program.num_regs();

        let had_error = with_lane_regs(num_regs, |regs| {
            let mut lane_buf = [0u8; TILE_LANES];
            if let Some(sel_indices) = view.sel_slice() {
                let active_n = sel_indices.len();
                let mut base = 0usize;
                while base < active_n {
                    let tile_len = (active_n - base).min(TILE_LANES);
                    // SAFETY: `view` borrows live column and selection slices for `0..active_n`.
                    let out = unsafe {
                        eval_tile(
                            &self.program,
                            view.cols_slice(),
                            &mut [],
                            Some(sel_indices),
                            base,
                            tile_len,
                            regs,
                        )
                    };
                    if out.error_mask != 0 {
                        return true;
                    }
                    counts.record(regs, tile_mask_for_len(tile_len));
                    let mask = out.active_mask;
                    if mask != 0 {
                        let full_64 = mask == u64::MAX && tile_len == TILE_LANES;
                        let cnt = if full_64 {
                            TILE_LANES
                        } else {
                            decode_mask_lanes(mask, &mut lane_buf)
                        };
                        let lanes_opt = (!full_64).then_some(&lane_buf[..cnt]);
                        if !self.lane_outputs.is_empty() {
                            let bufs = mats.get_or_insert_with(|| {
                                let init_cap = initial_lane_cap(cnt, max_kept);
                                self.lane_outputs
                                    .iter()
                                    .map(|spec| {
                                        LaneMaterializer::with_compact_capacity(
                                            &spec.data_type,
                                            init_cap,
                                            max_words,
                                        )
                                    })
                                    .collect()
                            });
                            for (spec, mat) in self.lane_outputs.iter().zip(bufs.iter_mut()) {
                                mat.append_compact_tile(
                                    kept_rows,
                                    mask,
                                    lanes_opt,
                                    regs,
                                    spec.reg.0 as usize,
                                );
                            }
                        }
                        if let Some(kb) = kept_buf.as_mut() {
                            let dst = &mut kb.0[kept_rows..kept_rows + cnt];
                            if full_64 {
                                dst.copy_from_slice(&sel_indices[base..base + TILE_LANES]);
                            } else {
                                for (d, &lane) in dst.iter_mut().zip(&lane_buf[..cnt]) {
                                    *d = sel_indices[base + lane as usize];
                                }
                            }
                        }
                        kept_rows += cnt;
                    }
                    base += tile_len;
                }
            } else {
                let mut base = 0usize;
                let mut word_idx = 0usize;
                while base < num_rows {
                    let tile_len = (num_rows - base).min(TILE_LANES);
                    let init_mask = match dense_sel_bm {
                        Some(bm) => bm.get_word(word_idx) & tile_mask_for_len(tile_len),
                        None => tile_mask_for_len(tile_len),
                    };
                    if init_mask != 0 {
                        // SAFETY: `view` borrows live dense column slices for `0..num_rows`.
                        let out = unsafe {
                            eval_tile_masked(
                                &self.program,
                                view.cols_slice(),
                                &mut [],
                                TileSlice {
                                    sel: None,
                                    base_idx: base,
                                    tile_len,
                                    active_mask: init_mask,
                                },
                                regs,
                            )
                        };
                        if out.error_mask != 0 {
                            return true;
                        }
                        counts.record(regs, init_mask);
                        let mask = out.active_mask;
                        if mask != 0 {
                            let full_64 = mask == u64::MAX && tile_len == TILE_LANES;
                            let cnt = if !self.lane_outputs.is_empty() {
                                let cnt = if full_64 {
                                    TILE_LANES
                                } else {
                                    decode_mask_lanes(mask, &mut lane_buf)
                                };
                                let lanes_opt = (!full_64).then_some(&lane_buf[..cnt]);
                                let bufs = mats.get_or_insert_with(|| {
                                    let init_cap = initial_lane_cap(cnt, max_kept);
                                    self.lane_outputs
                                        .iter()
                                        .map(|spec| {
                                            LaneMaterializer::with_compact_capacity(
                                                &spec.data_type,
                                                init_cap,
                                                max_words,
                                            )
                                        })
                                        .collect()
                                });
                                for (spec, mat) in self.lane_outputs.iter().zip(bufs.iter_mut()) {
                                    mat.append_compact_tile(
                                        kept_rows,
                                        mask,
                                        lanes_opt,
                                        regs,
                                        spec.reg.0 as usize,
                                    );
                                }
                                if let Some(kb) = kept_buf.as_mut() {
                                    let dst = &mut kb.0[kept_rows..kept_rows + cnt];
                                    let base_u32 = base as u32;
                                    if full_64 {
                                        for (i, d) in dst.iter_mut().enumerate() {
                                            *d = base_u32 + i as u32;
                                        }
                                    } else {
                                        for (d, &lane) in dst.iter_mut().zip(&lane_buf[..cnt]) {
                                            *d = base_u32 + u32::from(lane);
                                        }
                                    }
                                }
                                cnt
                            } else if let Some(kb) = kept_buf.as_mut() {
                                compact_tile_mask(mask, base as u32, tile_len, &mut kb.0, kept_rows)
                            } else {
                                mask.count_ones() as usize
                            };
                            kept_rows += cnt;
                        }
                    }
                    base += tile_len;
                    word_idx += 1;
                }
            }
            false
        });

        drop(view);
        if had_error {
            drop(mats);
            drop(kept_buf);
            drop(scratch);
            return self.replay_original(batch);
        }

        if kept_rows == 0 {
            let wall_ns = global.monotonic_ns().saturating_sub(t0_ns);
            self.record_fused_metrics(in_rows as u64, counts, 0, None, wall_ns);
            return Ok(None);
        }

        let all_dense_survived = kept_rows == num_rows;
        let kept_slice: &[u32] = kept_buf.as_ref().map_or(&[], |kb| &kb.0[..kept_rows]);

        // For pass-through / constant-only projections with high selectivity, keep zero-copy
        // columns with a lazy SelectivityVector instead of copying wide pass-through buffers.
        if self.lane_outputs.is_empty()
            && self.fallback_program.is_none()
            && !all_dense_survived
            && kept_rows.saturating_mul(4) >= num_rows
            && ((kept_rows as f64) / (num_rows as f64)) >= self.compaction_threshold
        {
            let mut cols = Vec::with_capacity(self.slots.len());
            for slot in &self.slots {
                match slot {
                    FusedProjectSlot::PassThrough(col_idx) => {
                        cols.push(batch.columns[*col_idx].clone());
                    }
                    FusedProjectSlot::Constant(sv) => {
                        cols.push(Vector::new_constant(sv.clone(), num_rows));
                    }
                    FusedProjectSlot::LaneOut(_) | FusedProjectSlot::Fallback(_) => {
                        unreachable!()
                    }
                }
            }
            let sel = SelectivityVector::from_sorted_u32_indices(num_rows, kept_slice);
            let out = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, num_rows)
                .map_err(ExecError::from_vector)?
                .with_selection(sel);
            let out_bytes = crate::flow::is_active().then(|| out.decoded_bytes() as u64);
            let wall_ns = global.monotonic_ns().saturating_sub(t0_ns);
            self.record_fused_metrics(in_rows as u64, counts, kept_rows as u64, out_bytes, wall_ns);
            return Ok(Some(out));
        }

        let mut fb_cols: Vec<Option<Vector>> = if let Some(fb) = &self.fallback_program {
            let eval_res = if all_dense_survived {
                fb.eval_checked_active(&batch, None)
            } else {
                let compact_fb = batch.take_shared(kept_slice);
                fb.eval_checked_active(&compact_fb, None)
            };
            match eval_res {
                Ok(cols) => cols.into_iter().map(Some).collect(),
                Err(err)
                    if matches!(
                        err.code,
                        ErrorCode::Cancelled | ErrorCode::MemoryLimitExceeded
                    ) =>
                {
                    return Err(err);
                }
                Err(_) => {
                    drop(mats);
                    drop(kept_buf);
                    drop(scratch);
                    return self.replay_original(batch);
                }
            }
        } else {
            Vec::new()
        };

        let mut lane_vecs: Vec<Option<Vector>> = mats
            .map(|bufs| {
                bufs.into_iter()
                    .map(|m| Some(m.into_vector(kept_rows)))
                    .collect()
            })
            .unwrap_or_default();

        let share_passthrough_slabs = kept_rows.saturating_mul(4) >= num_rows;
        let mut cols = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            match slot {
                FusedProjectSlot::PassThrough(col_idx) => {
                    if all_dense_survived {
                        cols.push(batch.columns[*col_idx].clone());
                    } else if share_passthrough_slabs {
                        cols.push(batch.columns[*col_idx].take_shared(kept_slice));
                    } else {
                        cols.push(batch.columns[*col_idx].take(kept_slice));
                    }
                }
                FusedProjectSlot::Constant(sv) => {
                    cols.push(Vector::new_constant(sv.clone(), kept_rows));
                }
                FusedProjectSlot::LaneOut(idx) => {
                    cols.push(lane_vecs[*idx].take().expect("lane output slot used once"));
                }
                FusedProjectSlot::Fallback(idx) => {
                    cols.push(fb_cols[*idx].take().expect("fallback slot used once"));
                }
            }
        }

        let out = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, kept_rows)
            .map_err(ExecError::from_vector)?;
        let out_bytes = crate::flow::is_active().then(|| out.decoded_bytes() as u64);
        let wall_ns = global.monotonic_ns().saturating_sub(t0_ns);
        self.record_fused_metrics(in_rows as u64, counts, kept_rows as u64, out_bytes, wall_ns);
        Ok(Some(out))
    }
}

pub(crate) fn step_output_schema(cur: &Schema, step: &StreamStep) -> Option<Schema> {
    match step {
        StreamStep::RuntimeFilter { .. }
        | StreamStep::Filter { .. }
        | StreamStep::Limit { .. }
        | StreamStep::CandidateJoin(_) => Some(cur.clone()),
        StreamStep::NotIn(op) => Some(op.output_schema().clone()),
        StreamStep::Project { op, .. } => Some(op.output_schema.as_ref().clone()),
        StreamStep::FusedFilterProject(op) => Some(op.output_schema().as_ref().clone()),
        StreamStep::ElidedJoinProject { output_schema, .. }
        | StreamStep::HashJoinProbe { output_schema, .. } => Some(output_schema.as_ref().clone()),
        StreamStep::RowNumbers { schema, .. } => Some(schema.as_ref().clone()),
        StreamStep::UniqueGroup { agg, .. } => Some(agg.output_schema.as_ref().clone()),
        StreamStep::Expand(_) | StreamStep::Unnest(_) | StreamStep::SetOpDedup(_) => None,
    }
}

/// Fuses maximal consecutive `Filter+ -> Project` runs inside `steps` into
/// [`StreamStep::FusedFilterProject`] using the pipeline's tracked input schemas.
///
/// Must be called late (in [`crate::engine::pipeline::stage`] after `variant_projection`) so
/// earlier passes inspect original `Filter`/`Project` steps.
pub(crate) fn fuse_filter_project_steps(
    source: &PipelineSource<'_>,
    steps: &mut Vec<StreamStep>,
    host: &Arc<goose_ir::GlobalContext>,
) {
    if !primitives_enabled_for_host(host) || steps.len() < 2 {
        return;
    }
    let Some(base_schema) = pipeline_source_schema(source) else {
        return;
    };

    let old_steps = std::mem::take(steps);
    let mut out = Vec::with_capacity(old_steps.len());
    let mut cur_schema: Option<Schema> = Some(base_schema);
    let mut iter = old_steps.into_iter().peekable();

    while let Some(step) = iter.next() {
        if matches!(step, StreamStep::Filter { .. })
            && let Some(input_schema) = cur_schema.clone()
        {
            let mut pending_filters = Vec::new();
            if let StreamStep::Filter { op, name } = step {
                pending_filters.push((op, name));
            }
            while matches!(iter.peek(), Some(StreamStep::Filter { .. })) {
                if let Some(StreamStep::Filter { op, name }) = iter.next() {
                    pending_filters.push((op, name));
                }
            }
            if matches!(iter.peek(), Some(StreamStep::Project { .. })) {
                let Some(StreamStep::Project { op, name }) = iter.next() else {
                    unreachable!()
                };
                let next_schema = op.output_schema.as_ref().clone();
                match FusedFilterProjectOp::try_compile(
                    Arc::new(input_schema),
                    pending_filters,
                    op,
                    name,
                    Arc::clone(host),
                ) {
                    Ok(fused) => {
                        out.push(StreamStep::FusedFilterProject(fused));
                    }
                    Err(unfused) => {
                        let (filters, proj_op, proj_name) = *unfused;
                        for (f_op, f_name) in filters {
                            out.push(StreamStep::Filter {
                                op: f_op,
                                name: f_name,
                            });
                        }
                        out.push(StreamStep::Project {
                            op: proj_op,
                            name: proj_name,
                        });
                    }
                }
                cur_schema = Some(next_schema);
                continue;
            }
            for (f_op, f_name) in pending_filters {
                out.push(StreamStep::Filter {
                    op: f_op,
                    name: f_name,
                });
            }
            continue;
        }

        cur_schema = cur_schema
            .as_ref()
            .and_then(|s| step_output_schema(s, &step));
        out.push(step);
    }

    *steps = out;
}
