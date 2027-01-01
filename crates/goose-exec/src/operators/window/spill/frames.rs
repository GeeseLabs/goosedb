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

//! Ordered partition frame evaluation.

use std::collections::VecDeque;

use crate::ExecError;
use crate::MemoryReservation;
use crate::operators::hash_agg::moments::Moments;
use crate::operators::window::Ordering;
use crate::operators::window::RowVector;
use crate::operators::window::ScalarValue;
use crate::operators::window::WindowExpr;
use crate::operators::window::WindowFunc;
use crate::operators::window::WindowStage;
use crate::operators::window::frames::FrameBounds;
use crate::operators::window::frames::OffsetTarget;
use crate::operators::window::frames::SlidingNumericAcc;
use crate::operators::window::frames::ntile_bucket;
use crate::operators::window::frames::resolve_offset_target;
use crate::operators::window::spill::DataType;
use crate::operators::window::spill::extrema::ExtremaQueue;
use crate::operators::window::spill::ordered::ValueCursor;
use crate::operators::window::spill::ordered::scalar_bytes;
use crate::operators::window::spill::runs::IndexedRun;
use crate::operators::window::spill::runs::WindowPrograms;

/// Amortized `O(1)` dual-stack associative queue over centered [`Moments`] for spilled sliding
/// window frames (`STDDEV`/`VARIANCE`/`SKEWNESS`/`KURTOSIS`). Falls back to linear rescan only
/// when the active window itself exceeds `MemoryPool` capacity.
struct SlidingMomentsQueue {
    func: goose_ir::AggFunc,
    front: Vec<Moments>,
    back: Vec<Moments>,
    back_acc: Moments,
    use_queue: bool,
    rescan_acc: Moments,
}

impl SlidingMomentsQueue {
    fn new(func: goose_ir::AggFunc) -> Self {
        Self {
            func,
            front: Vec::new(),
            back: Vec::new(),
            back_acc: Moments::new(func),
            use_queue: true,
            rescan_acc: Moments::new(func),
        }
    }

    fn reset(&mut self) {
        self.front.clear();
        self.back.clear();
        self.back_acc = Moments::new(self.func);
        self.rescan_acc = Moments::new(self.func);
    }

    fn disable_queue(&mut self, preserved: Moments) {
        self.use_queue = false;
        self.front = Vec::new();
        self.back = Vec::new();
        self.back_acc = Moments::new(self.func);
        self.rescan_acc = preserved;
    }

    fn ensure_push_capacity(
        &mut self,
        memory: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        if !self.use_queue || self.back.len() < self.back.capacity() {
            return Ok(());
        }
        let next_cap = self.back.capacity().saturating_mul(2).max(4);
        // Reserve for both `back` and a subsequent flip into `front` so `pop()` stays within
        // the already-admitted ceiling without ever exceeding `MemoryPool`.
        let total_slots = next_cap.saturating_add(self.front.capacity().max(next_cap));
        let target_bytes = total_slots.saturating_mul(size_of::<Moments>());
        match memory.try_resize(target_bytes) {
            Ok(()) => {
                self.back
                    .reserve_exact(next_cap.saturating_sub(self.back.len()));
                Ok(())
            }
            Err(error) if error.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                let combined = self.combined_moments()?;
                self.disable_queue(combined);
                memory.clear();
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn push(&mut self, value: &ScalarValue) -> exn::Result<(), ExecError> {
        let mut elem = Moments::new(self.func);
        if !elem.add_values(value, value) {
            exn::bail!(ExecError::overflow("Window moment overflow"));
        }
        if self.use_queue {
            if !self.back_acc.merge(&elem) {
                exn::bail!(ExecError::overflow("Window moment overflow"));
            }
            self.back.push(elem);
        } else if !self.rescan_acc.merge(&elem) {
            exn::bail!(ExecError::overflow("Window moment overflow"));
        }
        Ok(())
    }

    fn pop(&mut self) -> exn::Result<(), ExecError> {
        if self.front.is_empty() && !self.back.is_empty() {
            self.front.reserve_exact(self.back.len());
            let mut acc = Moments::new(self.func);
            while let Some(mut merged) = self.back.pop() {
                if !merged.merge(&acc) {
                    exn::bail!(ExecError::overflow("Window moment overflow"));
                }
                acc = merged.clone();
                self.front.push(merged);
            }
            self.back_acc = Moments::new(self.func);
        }
        self.front.pop();
        Ok(())
    }

    fn combined_moments(&self) -> exn::Result<Moments, ExecError> {
        if !self.use_queue {
            return Ok(self.rescan_acc.clone());
        }
        match (self.front.last(), self.back.is_empty()) {
            (None, true) => Ok(Moments::new(self.func)),
            (Some(f), true) => Ok(f.clone()),
            (None, false) => Ok(self.back_acc.clone()),
            (Some(f), false) => {
                let mut combined = f.clone();
                if !combined.merge(&self.back_acc) {
                    exn::bail!(ExecError::overflow("Window moment overflow"));
                }
                Ok(combined)
            }
        }
    }

    fn finish(&self) -> exn::Result<Option<f64>, ExecError> {
        Ok(self.combined_moments()?.finish(self.func))
    }
}

pub(crate) struct FrameState<'a> {
    expr: &'a WindowExpr,
    input_type: DataType,
    output_type: DataType,
    bounds: FrameBounds,
    keys: Option<[ValueCursor<'a>; 3]>,
    from: ValueCursor<'a>,
    until: ValueCursor<'a>,
    start: usize,
    end: usize,
    acc: SlidingNumericAcc,
    moments: Option<SlidingMomentsQueue>,
    float_memory: MemoryReservation,
    extremum: Option<(usize, ScalarValue)>,
    extremum_memory: MemoryReservation,
    non_null_positions: VecDeque<usize>,
    sliding: Option<ExtremaQueue<'a>>,
}

impl<'a> FrameState<'a> {
    pub fn new(
        stage: &'a WindowStage<'a>,
        run: &'a IndexedRun,
        expr: &'a WindowExpr,
        programs: &'a WindowPrograms,
        chunk_rows: usize,
    ) -> exn::Result<Self, ExecError> {
        let arg = expr.args.first();
        let filter = expr.filter.as_deref().map(|f| (f, &programs.filter));
        let input_type = arg
            .map(|argument| argument.data_type(&stage.input_schema))
            .transpose()
            .map_err(ExecError::from)?
            .unwrap_or(DataType::Null);
        let arg = arg.map(|e| (e, &programs.argument));
        let start_arg = if expr.func.is_offset() || expr.func == WindowFunc::NthValue {
            expr.args.get(1).map(|e| (e, &programs.offset))
        } else {
            arg
        };
        let sliding = (matches!(expr.func, WindowFunc::Min | WindowFunc::Max)
            && expr.frame.is_some_and(|frame| !frame.is_unbounded_start()))
        .then(|| {
            ExtremaQueue::new(
                stage,
                &input_type,
                chunk_rows.div_ceil(2).min(128),
                if expr.func == WindowFunc::Min {
                    Ordering::Less
                } else {
                    Ordering::Greater
                },
            )
        });
        Ok(Self {
            expr,
            input_type,
            output_type: expr.get_type(),
            bounds: FrameBounds::default(),
            keys: expr.frame.filter(|f| f.has_range_offset()).map(|_| {
                std::array::from_fn(|_| {
                    ValueCursor::new(
                        stage,
                        run,
                        Some((&expr.order_by[0].expr, &programs.range)),
                        None,
                    )
                })
            }),
            from: ValueCursor::new(stage, run, start_arg, filter),
            until: ValueCursor::new(stage, run, arg, filter),
            start: 0,
            end: 0,
            acc: SlidingNumericAcc::default(),
            moments: expr
                .func
                .aggregate()
                .filter(|f| f.uses_moments())
                .map(SlidingMomentsQueue::new),
            float_memory: stage.charge(),
            extremum: None,
            extremum_memory: stage.charge(),
            non_null_positions: VecDeque::new(),
            sliding,
        })
    }

    pub(crate) fn compute(
        &mut self,
        payload: &RowVector,
        local: usize,
        position: usize,
        peer: &std::ops::Range<usize>,
        partition: &std::ops::Range<usize>,
        dense_rank: usize,
    ) -> exn::Result<ScalarValue, ExecError> {
        let index = position - partition.start;
        let total = partition.end - partition.start;
        match self.expr.func {
            WindowFunc::RowNumber => return Ok(ScalarValue::Int64((index + 1) as i64)),
            WindowFunc::Rank => {
                return Ok(ScalarValue::Int64(
                    (peer.start - partition.start + 1) as i64,
                ));
            }
            WindowFunc::DenseRank => return Ok(ScalarValue::Int64(dense_rank as i64)),
            WindowFunc::Ntile => {
                return match self.until.get(position)? {
                    ScalarValue::Null(_) => Ok(self.null()),
                    ScalarValue::Int64(n) => Ok(ScalarValue::Int64(ntile_bucket(index, total, n)?)),
                    other => {
                        let Some(n) = other.as_integer().and_then(|v| i64::try_from(v).ok()) else {
                            exn::bail!(ExecError::type_mismatch(
                                "NTILE requires an integer bucket count"
                            ));
                        };
                        Ok(ScalarValue::Int64(ntile_bucket(index, total, n)?))
                    }
                };
            }
            WindowFunc::PercentRank => {
                let val = if total <= 1 {
                    0.0
                } else {
                    ((peer.start - partition.start) as f64) / ((total - 1) as f64)
                };
                return Ok(ScalarValue::Float64(val));
            }
            WindowFunc::CumeDist => {
                let val = ((peer.end - partition.start) as f64) / (total as f64);
                return Ok(ScalarValue::Float64(val));
            }
            WindowFunc::Lag | WindowFunc::Lead => {
                return self.offset(payload, local, index, partition);
            }
            _ => {}
        }
        let (lo, hi) = self
            .bounds
            .get(self.expr, position, peer, partition, |cursor, at| {
                self.keys.as_mut().expect("numeric RANGE cursors")[cursor].get(at)
            })?;
        match self.expr.func {
            WindowFunc::FirstValue | WindowFunc::LastValue | WindowFunc::NthValue => {
                self.frame_value(position, lo, hi)
            }
            WindowFunc::Min | WindowFunc::Max => self.extremum(lo, hi),
            _ => self.aggregate(lo, hi),
        }
    }

    fn frame_value(
        &mut self,
        position: usize,
        lo: usize,
        hi: usize,
    ) -> exn::Result<ScalarValue, ExecError> {
        let resolve_nth = |from: &mut ValueCursor<'a>| -> exn::Result<Option<usize>, ExecError> {
            match from.get(position)? {
                ScalarValue::Null(_) => Ok(None),
                ScalarValue::Int64(n) if n <= 0 => {
                    exn::bail!(ExecError::invalid_sql("NTH_VALUE index must be positive"))
                }
                ScalarValue::Int64(n) => Ok(usize::try_from(n - 1).ok()),
                other => match other.as_integer() {
                    Some(n) if n <= 0 => {
                        exn::bail!(ExecError::invalid_sql("NTH_VALUE index must be positive"))
                    }
                    Some(n) => Ok(usize::try_from(n - 1).ok()),
                    None => exn::bail!(ExecError::type_mismatch(
                        "NTH_VALUE index must be an integer"
                    )),
                },
            }
        };
        if !self.expr.ignore_nulls {
            return match self.expr.func {
                WindowFunc::FirstValue => {
                    if lo == hi {
                        Ok(self.null())
                    } else {
                        self.until.get(lo)
                    }
                }
                WindowFunc::LastValue => {
                    if lo == hi {
                        Ok(self.null())
                    } else {
                        self.until.get(hi - 1)
                    }
                }
                WindowFunc::NthValue => match resolve_nth(&mut self.from)? {
                    Some(off) => match lo.checked_add(off).filter(|&pos| pos < hi) {
                        Some(pos) => self.until.get(pos),
                        None => Ok(self.null()),
                    },
                    None => Ok(self.null()),
                },
                _ => unreachable!(),
            };
        }
        let regressed = lo < self.start || hi < self.end;
        match self.expr.func {
            WindowFunc::FirstValue | WindowFunc::LastValue => {
                if regressed
                    || self
                        .extremum
                        .as_ref()
                        .is_some_and(|(at, _)| *at < lo || *at >= hi)
                {
                    self.extremum = None;
                    self.extremum_memory.clear();
                    if regressed {
                        self.end = lo;
                    }
                }
                let first = self.expr.func == WindowFunc::FirstValue;
                self.end = self.end.max(lo);
                while self.end < hi && !(first && self.extremum.is_some()) {
                    let at = self.end;
                    let value = self.until.get(at)?;
                    if !value.is_null() {
                        self.extremum_memory.try_resize(scalar_bytes(&value))?;
                        self.extremum = Some((at, value));
                    }
                    self.end = at + 1;
                }
                self.start = lo;
                Ok(self
                    .extremum
                    .as_ref()
                    .map_or_else(|| self.null(), |(_, value)| value.clone()))
            }
            WindowFunc::NthValue => {
                if regressed {
                    self.non_null_positions.clear();
                    self.end = lo;
                }
                while self.non_null_positions.front().is_some_and(|&p| p < lo) {
                    self.non_null_positions.pop_front();
                }
                let scan = self.end.max(lo);
                for at in scan..hi {
                    if !self.until.get(at)?.is_null() {
                        self.non_null_positions.push_back(at);
                    }
                }
                self.start = lo;
                self.end = hi;
                self.extremum_memory.try_resize(
                    self.non_null_positions
                        .capacity()
                        .saturating_mul(size_of::<usize>()),
                )?;
                match resolve_nth(&mut self.from)? {
                    Some(off) => match self.non_null_positions.get(off).copied() {
                        Some(pos) => self.until.get(pos),
                        None => Ok(self.null()),
                    },
                    None => Ok(self.null()),
                }
            }
            _ => unreachable!(),
        }
    }

    fn null(&self) -> ScalarValue {
        ScalarValue::Null(self.output_type.clone())
    }

    fn offset(
        &mut self,
        payload: &RowVector,
        local: usize,
        index: usize,
        partition: &std::ops::Range<usize>,
    ) -> exn::Result<ScalarValue, ExecError> {
        let position = partition.start + index;
        let offset = (self.expr.args.len() > 1)
            .then(|| self.from.get(position))
            .transpose()?;
        let target = if !self.expr.ignore_nulls {
            resolve_offset_target(
                self.expr.func,
                offset,
                index,
                partition.end - partition.start,
            )?
            .map_in_bounds(|t| partition.start + t)
        } else {
            let step = match offset {
                None => 1usize,
                Some(ScalarValue::Null(_)) => return Ok(self.null()),
                Some(v) => {
                    let Some(n) = v.as_integer() else {
                        exn::bail!(ExecError::type_mismatch("Window offset must be an integer"));
                    };
                    if n < 0 {
                        exn::bail!(ExecError::invalid_sql("Window offset must be non-negative"));
                    }
                    match usize::try_from(n) {
                        Ok(k) => k,
                        Err(_) => {
                            return self.offset_default(payload, local);
                        }
                    }
                }
            };
            if step == 0 {
                OffsetTarget::InBounds(position)
            } else if self.expr.func == WindowFunc::Lag {
                let scan = self.end.max(partition.start);
                for at in scan..position {
                    if !self.until.get(at)?.is_null() {
                        self.non_null_positions.push_back(at);
                    }
                }
                self.end = position;
                self.extremum_memory.try_resize(
                    self.non_null_positions
                        .capacity()
                        .saturating_mul(size_of::<usize>()),
                )?;
                self.non_null_positions
                    .len()
                    .checked_sub(step)
                    .and_then(|idx| self.non_null_positions.get(idx).copied())
                    .map_or(OffsetTarget::OutOfBounds, OffsetTarget::InBounds)
            } else {
                while self
                    .non_null_positions
                    .front()
                    .is_some_and(|&p| p <= position)
                {
                    self.non_null_positions.pop_front();
                }
                let mut scan = self.end.max(position + 1);
                while self.non_null_positions.len() < step && scan < partition.end {
                    if !self.until.get(scan)?.is_null() {
                        self.non_null_positions.push_back(scan);
                    }
                    scan += 1;
                }
                self.end = scan;
                self.extremum_memory.try_resize(
                    self.non_null_positions
                        .capacity()
                        .saturating_mul(size_of::<usize>()),
                )?;
                self.non_null_positions
                    .get(step - 1)
                    .copied()
                    .map_or(OffsetTarget::OutOfBounds, OffsetTarget::InBounds)
            }
        };
        match target {
            OffsetTarget::InBounds(at) => self.until.get(at),
            OffsetTarget::Null => Ok(self.null()),
            OffsetTarget::OutOfBounds => self.offset_default(payload, local),
        }
    }

    fn offset_default(
        &self,
        payload: &RowVector,
        local: usize,
    ) -> exn::Result<ScalarValue, ExecError> {
        if let Some(default) = self.expr.args.get(2) {
            crate::expr_compile::ExprCompiler::eval_on_rows(default, payload, &[local as u32])
                .map(|values| values.get_scalar(0))
        } else {
            Ok(self.null())
        }
    }

    fn aggregate(&mut self, lo: usize, hi: usize) -> exn::Result<ScalarValue, ExecError> {
        if let Some(queue) = &mut self.moments {
            if lo < self.start || hi < self.end || lo >= self.end {
                queue.reset();
                self.start = lo;
                self.end = lo;
            } else if queue.use_queue {
                for _ in self.start..lo {
                    queue.pop()?;
                }
                self.start = lo;
            } else if lo != self.start {
                queue.reset();
                self.start = lo;
                self.end = lo;
            }
            for at in self.end..hi {
                let value = self.until.get(at)?;
                queue.ensure_push_capacity(&mut self.float_memory)?;
                queue.push(&value)?;
            }
            self.end = hi;
            return Ok(queue
                .finish()?
                .map_or_else(|| self.null(), ScalarValue::Float64));
        }
        if lo < self.start || hi < self.end {
            self.acc = SlidingNumericAcc::default();
            self.float_memory.clear();
            self.start = lo;
            self.end = lo;
        }
        // Float values leave the frame through the accumulator's retained stacks.
        // Without memory for them, a frame that drops a value restarts its fold.
        // Subtracting would change rounding and NaNs.
        let float = self.input_type.is_float() && self.expr.func != WindowFunc::Count;
        if float && lo != self.start && !self.acc.removes_floats() {
            self.acc.reset_float();
            self.end = lo;
        } else {
            for at in self.start..lo.min(self.end) {
                let value = self.from.get(at)?;
                self.acc.add_scalar(self.expr.func, value, -1);
            }
        }
        for at in self.end.max(lo)..hi {
            let value = self.until.get(at)?;
            self.acc.add_scalar(self.expr.func, value, 1);
        }
        if float && self.acc.removes_floats() {
            match self.float_memory.try_resize(self.acc.retained_bytes()) {
                Ok(()) => {}
                Err(error) if error.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    self.acc.stop_retaining();
                    self.float_memory.clear();
                }
                Err(error) => return Err(error),
            }
        }
        self.start = lo;
        self.end = hi;
        self.acc
            .finalize_scalar(self.expr.func, &self.input_type, &self.output_type)
    }

    fn extremum(&mut self, lo: usize, hi: usize) -> exn::Result<ScalarValue, ExecError> {
        let regressed = lo < self.start || hi < self.end;
        if let Some(queue) = &mut self.sliding {
            if regressed {
                queue.clear();
                self.end = lo;
            } else {
                queue.discard_before(lo)?;
            }
            for at in self.end.max(lo)..hi {
                queue.push(at, self.until.get(at)?)?;
            }
            self.start = lo;
            self.end = hi;
            return Ok(queue.result()?.unwrap_or_else(|| self.null()));
        }
        let mut scan = self.end.max(lo);
        if regressed
            || self
                .extremum
                .as_ref()
                .is_some_and(|(at, _)| *at < lo || *at >= hi)
        {
            self.extremum = None;
            self.extremum_memory.clear();
            scan = lo;
        }
        for at in scan..hi {
            let value = self.until.get(at)?;
            if value.is_null() {
                continue;
            }
            let better = self.extremum.as_ref().is_none_or(|(_, winner)| {
                if self.expr.func == WindowFunc::Min {
                    value < *winner
                } else {
                    value > *winner
                }
            });
            if better {
                self.extremum_memory.try_resize(scalar_bytes(&value))?;
                self.extremum = Some((at, value));
            }
        }
        self.start = lo;
        self.end = hi;
        Ok(self
            .extremum
            .as_ref()
            .map_or_else(|| self.null(), |(_, value)| value.clone()))
    }
}
