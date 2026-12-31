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

//! Late-fused arbitrary `(Filter | Project)+` single-pass 64-lane register-tile operator.
//!
//! Installed in [`crate::engine::pipeline::stage`] after `variant_projection` so upstream
//! planning passes (`grouping/*`, `FusedAggPlan`, `variant_projection`) continue observing
//! unmodified `Filter`/`Project` steps. Evaluates any maximal contiguous `(Filter | Project)+`
//! sequence of length >= 2 inside one [`LaneProgram`](crate::primitives::lane_ir::LaneProgram),
//! keeping intermediate projected values in registers, computing downstream steps only on
//! surviving lanes, and restoring the exact `FilterExec` / `ProjectExec` profile tree.

use std::sync::Arc;

use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::ProfileOperatorKind as Kind;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::filter::FilterOp;
use crate::operators::project::ProjectOp;
use crate::primitives::compact::compact_tile_mask;
use crate::primitives::compact::decode_mask_lanes;
use crate::primitives::lane_ir::FilterCounts;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileHostEnv;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::TileVecFile;
use crate::primitives::lane_ir::eval_tile_masked_with_host;
use crate::primitives::lane_ir::materializer::LaneMaterializer;
use crate::primitives::lane_ir::operators::KeptIndicesBuf;
use crate::primitives::lane_ir::operators::LaneProjection;
use crate::primitives::lane_ir::operators::TileEvalRelease;
use crate::primitives::lane_ir::operators::TileRegView;
use crate::primitives::lane_ir::operators::with_lane_regs;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::pipeline::pipeline_source_schema;
use crate::primitives::pipeline::primitives_enabled_for_host;
use crate::primitives::span::HostBatchView;

/// Individual operator retained inside a fused `(Filter | Project)+` chain for exact profiling,
/// per-step metrics attribution, and schema-mismatch replay fallback.
pub(crate) enum FusedStep {
    Filter { op: FilterOp, name: String },
    Project { op: ProjectOp, name: String },
}

impl FusedStep {
    fn from_stream_step(step: StreamStep) -> Self {
        match step {
            StreamStep::Filter { op, name } => Self::Filter { op, name },
            StreamStep::Project { op, name } => Self::Project { op, name },
            _ => unreachable!("only Filter and Project steps enter a fused chain"),
        }
    }

    fn into_stream_step(self) -> StreamStep {
        match self {
            Self::Filter { op, name } => StreamStep::Filter { op, name },
            Self::Project { op, name } => StreamStep::Project { op, name },
        }
    }

    fn metrics(&self) -> &OperatorMetrics {
        match self {
            Self::Filter { op, .. } => &op.metrics,
            Self::Project { op, .. } => &op.metrics,
        }
    }
}

/// Fused single-pass `(Filter | Project)+` chain operator.
pub struct FusedFilterProjectOp {
    projection: LaneProjection,
    /// Preserves `CompiledFilter`'s `O(dict_size)` fast path when the chain begins with a simple
    /// single-column filter predicate over a dictionary-encoded base column.
    simple_single_dict_filter_col: Option<usize>,
    has_filters: bool,
    need_kept_indices: bool,
    compaction_threshold: f64,
    output_schema: Arc<Schema>,
    steps: Vec<FusedStep>,
    host: Arc<goose_ir::GlobalContext>,
}

impl FusedFilterProjectOp {
    /// Attempts to compile a contiguous `(Filter | Project)+` sequence of length >= 2 into a
    /// single `LaneProgram`. Returns `Err(steps)` unchanged if lowering fails or primitives are
    /// disabled.
    pub(crate) fn try_compile_chain(
        input_schema: Arc<Schema>,
        steps: Vec<FusedStep>,
        host: Arc<goose_ir::GlobalContext>,
    ) -> Result<Box<Self>, Vec<FusedStep>> {
        if !primitives_enabled_for_host(&host) || steps.len() < 2 {
            return Err(steps);
        }

        let mut lowerer = LaneLowerer::from_schema(Arc::clone(&input_schema)).with_host_calls();
        let mut cur_schema = Arc::clone(&input_schema);
        let mut seen_project = false;
        let mut has_filters = false;
        let mut simple_single_dict_filter_col = None;

        for step in &steps {
            match step {
                FusedStep::Filter { op, .. } => {
                    has_filters = true;
                    if op
                        .compiled_program(&cur_schema)
                        .and_then(|p| lowerer.lower_bound_filter(p, &cur_schema))
                        .is_none()
                    {
                        return Err(steps);
                    }
                    if !seen_project {
                        simple_single_dict_filter_col = lowerer.simple_filter_column();
                    }
                }
                FusedStep::Project { op, .. } => {
                    seen_project = true;
                    if op
                        .compiled_program(&cur_schema)
                        .and_then(|p| {
                            lowerer.lower_bound_project_with_schema(
                                p,
                                &cur_schema,
                                &op.output_schema,
                            )
                        })
                        .is_none()
                    {
                        return Err(steps);
                    }
                    cur_schema = Arc::clone(&op.output_schema);
                }
            }
        }

        let Some(projection) = LaneProjection::from_chain(lowerer, &cur_schema) else {
            return Err(steps);
        };
        let need_kept_indices = projection.needs_kept_indices();
        let compaction_threshold = if has_filters {
            steps
                .iter()
                .filter_map(|s| match s {
                    FusedStep::Filter { op, .. } => Some(op.compaction_threshold),
                    FusedStep::Project { .. } => None,
                })
                .fold(0.0f64, f64::max)
        } else {
            0.0
        };

        Ok(Box::new(Self {
            projection,
            simple_single_dict_filter_col,
            has_filters,
            need_kept_indices,
            compaction_threshold,
            output_schema: cur_schema,
            steps,
            host,
        }))
    }

    #[inline]
    pub(crate) fn metrics(&self) -> &OperatorMetrics {
        self.steps
            .last()
            .expect("fused chain has at least two steps")
            .metrics()
    }

    #[inline]
    pub(crate) fn output_schema(&self) -> &Arc<Schema> {
        &self.output_schema
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub(crate) fn program_stats(&self) -> (usize, usize) {
        (
            self.projection.program.insts.len(),
            self.projection.program.num_regs(),
        )
    }

    pub(crate) fn profile_node(&self, mut child: ExecutionProfileNode) -> ExecutionProfileNode {
        for step in &self.steps {
            child = match step {
                FusedStep::Filter { op, name } => ExecutionProfileNode {
                    kind: Kind::Filter,
                    rf_meta: Default::default(),
                    operator: name.clone(),
                    metrics: op.metrics.snapshot(),
                    children: vec![child],
                },
                FusedStep::Project { op, name } => ExecutionProfileNode {
                    kind: Kind::Project,
                    rf_meta: Default::default(),
                    operator: name.clone(),
                    metrics: op.metrics.snapshot(),
                    children: vec![child],
                },
            };
        }
        child
    }

    fn replay_original(&self, mut batch: RowVector) -> exn::Result<Option<RowVector>, ExecError> {
        for step in &self.steps {
            match step {
                FusedStep::Filter { op, .. } => match op.process(batch)? {
                    Some(next) => batch = next,
                    None => return Ok(None),
                },
                FusedStep::Project { op, .. } => batch = op.process(batch)?,
            }
        }
        Ok(Some(batch))
    }

    fn record_fused_metrics(
        &self,
        mut cur_rows: u64,
        counts: FilterCounts<'_>,
        kept_rows: u64,
        out_bytes: Option<u64>,
        wall_ns: u64,
    ) {
        let mut filter_outputs = counts.into_outputs(kept_rows);
        let last_idx = self.steps.len().saturating_sub(1);
        for (idx, step) in self.steps.iter().enumerate() {
            let is_last = idx == last_idx;
            match step {
                FusedStep::Filter { op, .. } => {
                    let m = &op.metrics;
                    m.add_rows_in(cur_rows);
                    m.add_batches_in(1);
                    let rows = filter_outputs.next().unwrap_or(kept_rows);
                    if rows == 0 {
                        m.add_wall_ns(wall_ns);
                        return;
                    }
                    m.add_rows_out(rows);
                    m.add_batches_out(1);
                    if let Some(bytes) = out_bytes {
                        m.add_output_bytes(bytes);
                    }
                    if is_last {
                        m.add_wall_ns(wall_ns);
                    }
                    cur_rows = rows;
                }
                FusedStep::Project { op, .. } => {
                    let m = &op.metrics;
                    m.add_rows_in(cur_rows);
                    m.add_batches_in(1);
                    m.add_rows_out(cur_rows);
                    m.add_batches_out(1);
                    if is_last {
                        m.add_wall_ns(wall_ns);
                    }
                }
            }
        }
    }

    pub(crate) fn process(&self, batch: RowVector) -> exn::Result<Option<RowVector>, ExecError> {
        if !self.projection.program.matches_input(&batch) {
            return self.replay_original(batch);
        }

        let global = &self.host;
        let t0_ns = global.monotonic_ns();
        let num_rows = batch.num_rows;
        let in_rows = batch.active_rows();
        let mut counts = self.projection.program.filter_counts();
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
        if self.projection.prefers_dictionary(&batch) {
            return self.replay_original(batch);
        }

        let LaneProjection {
            program,
            lane_outputs,
            fallback_program,
            ..
        } = &self.projection;

        // Pure pass-through / constant `Project+` chains with no filters and no intermediate
        // register instructions assemble zero-copy without entering the tile loop.
        if !self.has_filters
            && lane_outputs.is_empty()
            && fallback_program.is_none()
            && program.insts.is_empty()
        {
            let cols = self
                .projection
                .assemble(num_rows, &batch, None, Vec::new(), Vec::new())?;
            let mut out = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, num_rows)
                .map_err(ExecError::from_vector)?;
            if let Some(sel) = batch.selection {
                out = out.with_selection(sel);
            }
            let out_bytes = crate::flow::is_active().then(|| out.decoded_bytes() as u64);
            let wall_ns = global.monotonic_ns().saturating_sub(t0_ns);
            self.record_fused_metrics(in_rows as u64, counts, in_rows as u64, out_bytes, wall_ns);
            return Ok(Some(out));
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
            Some(&program.used_cols),
            batch.selection.as_ref().filter(|_| dense_sel_bm.is_none()),
        ) else {
            return self.replay_original(batch);
        };

        let max_kept = in_rows;
        let track_kept = self.need_kept_indices && (self.has_filters || batch.selection.is_some());
        let kept_bytes = if track_kept {
            max_kept.saturating_mul(size_of::<u32>())
        } else {
            0
        };
        let mut scratch = EvalScratchGuard::default();
        if let Err(err) = scratch.try_reserve_total(kept_bytes) {
            return Err(ExecError::from_vector(err));
        }

        // Lazily initialize output buffers on the first surviving tile so 0%-survival batches
        // perform zero output allocations.
        let mut mats: Option<Vec<LaneMaterializer>> = None;
        let mut kept_buf = if track_kept {
            Some(KeptIndicesBuf::take_sized(max_kept))
        } else {
            None
        };
        let mut kept_rows = 0usize;
        let num_regs = program.num_regs();
        let has_host = program.has_host_ops();
        let mut vecs = has_host.then(|| TileVecFile::for_program(program));

        let result = with_lane_regs(num_regs, |regs| {
            let mut lane_buf = [0u8; TILE_LANES];
            let sel = view.sel_slice();
            let rows = view.active_len() as usize;
            for base in (0..rows).step_by(TILE_LANES) {
                let tile_len = (rows - base).min(TILE_LANES);
                let full_mask = tile_mask_for_len(tile_len);
                let init_mask =
                    dense_sel_bm.map_or(full_mask, |bm| bm.get_word(base / TILE_LANES) & full_mask);
                if init_mask == 0 {
                    continue;
                }
                let tile_mark = if has_host {
                    goose_vector::eval_memory::held_bytes()
                } else {
                    0
                };
                let mut host_env = vecs.as_mut().map(|v| TileHostEnv {
                    batch: &batch,
                    vecs: v,
                });
                // SAFETY: The view borrows the input and its selection for this loop.
                // The tile stays within either the selected indices or the dense row range.
                let out = unsafe {
                    eval_tile_masked_with_host(
                        program,
                        view.cols_slice(),
                        &mut [],
                        TileSlice {
                            sel,
                            base_idx: base,
                            tile_len,
                            active_mask: init_mask,
                        },
                        regs,
                        host_env.as_mut(),
                    )
                };
                let _tile_release = TileEvalRelease(if has_host {
                    goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark)
                } else {
                    0
                });
                if out.error_mask != 0 {
                    let err = out.sql_error_with_host(program, regs, vecs.as_mut());
                    if let Some(v) = vecs.as_mut() {
                        v.clear_tile();
                    }
                    return Err(err);
                }
                counts.record(regs, init_mask);
                let mask = out.active_mask;
                if mask == 0 {
                    if let Some(v) = vecs.as_mut() {
                        v.clear_tile();
                    }
                    continue;
                }
                if lane_outputs.is_empty() && sel.is_none() {
                    kept_rows += if let Some(kb) = kept_buf.as_mut() {
                        compact_tile_mask(mask, base as u32, tile_len, &mut kb.0, kept_rows)
                    } else {
                        mask.count_ones() as usize
                    };
                    if let Some(v) = vecs.as_mut() {
                        v.clear_tile();
                    }
                    continue;
                }
                let full = mask == u64::MAX;
                let cnt = if full {
                    TILE_LANES
                } else {
                    decode_mask_lanes(mask, &mut lane_buf)
                };
                let lanes = (!full).then_some(&lane_buf[..cnt]);
                if !lane_outputs.is_empty() {
                    let remaining = rows - base - tile_len;
                    let max_possible = max_kept.min(kept_rows + cnt + remaining);
                    let bufs = match mats.as_mut() {
                        Some(b) => b,
                        None => {
                            let init_cap = if cnt == tile_len {
                                max_possible
                            } else {
                                cnt.next_power_of_two().min(max_possible)
                            };
                            let built = match self
                                .projection
                                .try_materializers_metered(init_cap, &mut scratch)
                            {
                                Ok(b) => b,
                                Err(err)
                                    if err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                                        && init_cap > cnt =>
                                {
                                    match self
                                        .projection
                                        .try_materializers_metered(cnt, &mut scratch)
                                    {
                                        Ok(b) => b,
                                        Err(e) => {
                                            if let Some(v) = vecs.as_mut() {
                                                v.clear_tile();
                                            }
                                            return Err(Some(e));
                                        }
                                    }
                                }
                                Err(err) => {
                                    if let Some(v) = vecs.as_mut() {
                                        v.clear_tile();
                                    }
                                    return Err(Some(err));
                                }
                            };
                            mats.insert(built)
                        }
                    };
                    let tile_view = TileRegView {
                        program,
                        regs,
                        vecs: vecs.as_ref(),
                    };
                    for (spec, mat) in lane_outputs.iter().zip(bufs.iter_mut()) {
                        let needs_valid = (regs.valid[spec.reg.0 as usize] & mask) != mask;
                        if let Err(err) = mat.ensure_append_metered(
                            &spec.data_type,
                            kept_rows + cnt,
                            max_possible,
                            needs_valid,
                            &mut scratch,
                        ) {
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(Some(err));
                        }
                        if let Err(err) =
                            mat.append_tile(kept_rows, mask, lanes, tile_view, spec.reg)
                        {
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(Some(err));
                        }
                    }
                }
                if let Some(kb) = kept_buf.as_mut() {
                    let dst = &mut kb.0[kept_rows..kept_rows + cnt];
                    match (sel, lanes) {
                        (Some(indices), None) => dst.copy_from_slice(&indices[base..base + cnt]),
                        (Some(indices), Some(lanes)) => {
                            for (d, &lane) in dst.iter_mut().zip(lanes) {
                                *d = indices[base + lane as usize];
                            }
                        }
                        (None, None) => {
                            for (i, d) in dst.iter_mut().enumerate() {
                                *d = (base + i) as u32;
                            }
                        }
                        (None, Some(lanes)) => {
                            for (d, &lane) in dst.iter_mut().zip(lanes) {
                                *d = base as u32 + u32::from(lane);
                            }
                        }
                    }
                }
                if let Some(v) = vecs.as_mut() {
                    v.clear_tile();
                }
                kept_rows += cnt;
            }
            Ok(())
        });

        drop(view);
        if let Err(error) = result {
            if let Some(error) = error {
                return Err(error);
            }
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
        if lane_outputs.is_empty()
            && fallback_program.is_none()
            && !all_dense_survived
            && kept_rows.saturating_mul(4) >= num_rows
            && ((kept_rows as f64) / (num_rows as f64)) >= self.compaction_threshold
        {
            let sel =
                SelectivityVector::try_from_sorted_u32_indices(num_rows, kept_slice, |bytes| {
                    scratch.try_reserve_additional(bytes)
                })
                .map_err(ExecError::from_vector)?;
            let cols = self
                .projection
                .assemble(num_rows, &batch, None, Vec::new(), Vec::new())?;
            let out = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, num_rows)
                .map_err(ExecError::from_vector)?
                .with_selection(sel);
            let out_bytes = crate::flow::is_active().then(|| out.decoded_bytes() as u64);
            let wall_ns = global.monotonic_ns().saturating_sub(t0_ns);
            self.record_fused_metrics(in_rows as u64, counts, kept_rows as u64, out_bytes, wall_ns);
            return Ok(Some(out));
        }

        // The fallback can return an input by reference. Keep its gathered buffers
        // charged through assembly and reuse those same columns for pass-through.
        let compact = if fallback_program.is_some() && !all_dense_survived {
            let bytes = batch.columns.iter().fold(0usize, |total, col| {
                total.saturating_add(col.gather_buffer_bytes(kept_rows))
            });
            scratch
                .try_reserve_additional(bytes)
                .map_err(ExecError::from_vector)?;
            Some(batch.take_shared(kept_slice))
        } else {
            None
        };
        let source = compact.as_ref().unwrap_or(&batch);
        let fb_cols = if let Some(fb) = fallback_program {
            fb.eval(source, None, false)?
        } else {
            Vec::new()
        };

        let gather = (!all_dense_survived && compact.is_none() && track_kept).then_some(kept_slice);
        let cols = self.projection.assemble(
            kept_rows,
            source,
            gather,
            mats.unwrap_or_default(),
            fb_cols,
        )?;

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
        StreamStep::AggregateInputs(op) => Some(op.output_schema.as_ref().clone()),
        StreamStep::FusedFilterProject(op) => Some(op.output_schema().as_ref().clone()),
        StreamStep::ElidedJoinProject { output_schema, .. }
        | StreamStep::HashJoinProbe { output_schema, .. } => Some(output_schema.as_ref().clone()),
        StreamStep::RowNumbers { schema, .. } => Some(schema.as_ref().clone()),
        StreamStep::UniqueGroup { agg, .. } => Some(agg.output_schema.as_ref().clone()),
        StreamStep::Expand(_) | StreamStep::Unnest(_) | StreamStep::SetOpDedup(_) => None,
    }
}

/// Fuses maximal consecutive `(Filter | Project)+` runs (length >= 2) inside `steps` into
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
        if matches!(step, StreamStep::Filter { .. } | StreamStep::Project { .. })
            && let Some(input_schema) = cur_schema.clone()
        {
            let mut run = vec![FusedStep::from_stream_step(step)];
            while matches!(
                iter.peek(),
                Some(StreamStep::Filter { .. } | StreamStep::Project { .. })
            ) {
                if let Some(next) = iter.next() {
                    run.push(FusedStep::from_stream_step(next));
                }
            }
            let next_schema = run
                .iter()
                .rev()
                .find_map(|s| match s {
                    FusedStep::Project { op, .. } => Some(op.output_schema.as_ref().clone()),
                    FusedStep::Filter { .. } => None,
                })
                .unwrap_or_else(|| input_schema.clone());
            if run.len() >= 2 {
                match FusedFilterProjectOp::try_compile_chain(
                    Arc::new(input_schema),
                    run,
                    Arc::clone(host),
                ) {
                    Ok(fused) => {
                        out.push(StreamStep::FusedFilterProject(fused));
                    }
                    Err(unfused) => {
                        for s in unfused {
                            out.push(s.into_stream_step());
                        }
                    }
                }
            } else {
                for s in run {
                    out.push(s.into_stream_step());
                }
            }
            cur_schema = Some(next_schema);
            continue;
        }

        cur_schema = cur_schema
            .as_ref()
            .and_then(|s| step_output_schema(s, &step));
        out.push(step);
    }

    *steps = out;
}
