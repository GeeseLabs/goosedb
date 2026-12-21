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

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Partitioning;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_expr;
use crate::expr_eval::eval_filter;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::spill_arbiter::CheckCancelled;

// Admit checked-expression copies, literal keys and lookup tables before
// lowering. The retained program replaces this temporary high-water estimate.
fn matcher_workspace(exprs: &[Expr]) -> usize {
    let mut bytes = 0usize;
    let mut patterns = goose_ir::hash::TableSet::default();
    for expr in exprs {
        expr.any_expr(&mut |node| {
            match node {
                Expr::InList { list, .. } => {
                    bytes = bytes
                        .saturating_add(list.len().saturating_mul(3 * size_of::<Expr>() + 128));
                }
                Expr::ScalarFunction { func, args, .. }
                    if matches!(
                        func,
                        ScalarFunc::Like
                            | ScalarFunc::RegexpMatches
                            | ScalarFunc::RegexpReplace
                            | ScalarFunc::RegexpExtract
                    ) =>
                {
                    let [_, Expr::Literal(ScalarValue::Utf8(pattern)), tail @ ..] = args.as_slice()
                    else {
                        return false;
                    };
                    if !tail.iter().all(|arg| matches!(arg, Expr::Literal(_)))
                        || !patterns.insert((*func, &args[1..]))
                    {
                        return false;
                    }
                    let budget = if *func == ScalarFunc::Like {
                        pattern.len().min(256) * 64
                    } else {
                        let index = usize::from(*func != ScalarFunc::RegexpMatches);
                        let flags = match tail.get(index) {
                            Some(Expr::Literal(ScalarValue::Utf8(s))) => s.as_str(),
                            _ => "",
                        };
                        goose_function::CompiledRegexMatcher::compile_budget(*func, pattern, flags)
                    };
                    bytes = bytes.saturating_add(budget);
                }
                Expr::Literal(value) => {
                    let payload = match value {
                        ScalarValue::Utf8(s) => s.len(),
                        ScalarValue::Binary(b) => b.len(),
                        ScalarValue::Variant(v) => v.as_bytes().len(),
                        _ => 0,
                    };
                    bytes = bytes.saturating_add(payload.saturating_mul(4));
                }
                _ => {}
            }
            false
        });
    }
    bytes
}

fn is_passthrough_expr(expr: &Expr) -> bool {
    matches!(expr, Expr::Column { .. } | Expr::Literal(_))
}

/// Publish only admitted programs. A failed admission leaves the cache retryable.
/// The charge lives as long as the shared program, independent of batch scratch.
#[derive(Default)]
pub struct ProgramCache {
    pub program: OnceLock<Option<CompiledProgram>>,
    charge: parking_lot::Mutex<(
        Option<MemoryReservation>,
        goose_vector::eval_memory::EvalScratchGuard,
    )>,
}

impl ProgramCache {
    fn set_pool(&mut self, pool: Option<&Arc<MemoryPool>>) {
        self.charge.get_mut().0 = pool
            .filter(|p| p.is_bounded())
            .map(|p| MemoryReservation::new(Some(p.clone()), "CompiledProgram"));
    }

    pub fn get(
        &self,
        exprs: &[Expr],
        compile: impl FnOnce() -> Option<CompiledProgram>,
    ) -> exn::Result<Option<&CompiledProgram>, ExecError> {
        if self.program.get().is_none() {
            let mut charge = self.charge.lock();
            if self.program.get().is_none() {
                let _scope = charge
                    .0
                    .as_ref()
                    .and_then(MemoryReservation::pool)
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let bounded = goose_vector::eval_memory::is_active();
                let mut resize = |bytes| {
                    if let Some(reservation) = &mut charge.0 {
                        reservation.try_resize(bytes)
                    } else {
                        charge.1.try_resize(bytes).map_err(ExecError::from_vector)
                    }
                };
                if bounded {
                    resize(matcher_workspace(exprs))?;
                }
                let program = compile();
                if bounded {
                    let bytes = program
                        .as_ref()
                        .map_or(0, CompiledProgram::approx_memory_bytes);
                    if let Err(err) = resize(bytes) {
                        resize(0)?;
                        if err.code == ErrorCode::MemoryLimitExceeded
                            && !program.as_ref().is_some_and(CompiledProgram::has_matchers)
                            && exprs.iter().all(is_passthrough_expr)
                        {
                            return Ok(None);
                        }
                        return Err(err);
                    }
                }
                let _ = self.program.set(program);
            }
        }
        Ok(self.program.get().and_then(Option::as_ref))
    }
}

/// Share a DAG only when evaluation order cannot affect which expression fails.
pub struct CompiledKeys {
    exprs: Vec<Expr>,
    programs: KeyPrograms,
}

impl CompiledKeys {
    pub fn new(exprs: Vec<Expr>, schema: &Arc<Schema>) -> Self {
        Self {
            programs: KeyPrograms::new(&exprs, schema),
            exprs,
        }
    }

    pub(crate) fn sort(keys: &[SortExpr], schema: &Arc<Schema>) -> Self {
        Self::new(keys.iter().map(|k| k.expr.clone()).collect(), schema)
    }

    pub fn eval(&self, batch: &RowVector) -> exn::Result<Vec<Vector>, ExecError> {
        self.programs.eval(&self.exprs, batch)
    }

    pub fn eval_one(&self, i: usize, batch: &RowVector) -> exn::Result<Vector, ExecError> {
        self.programs.eval_one(i, &self.exprs[i], batch)
    }
}

// Join plans already own the keys. Cache only programs and borrow the original
// expressions for compilation and schema-drift fallback.
pub struct KeyPrograms {
    schema: Arc<Schema>,
    shareable: bool,
    pub shared: ProgramCache,
    ordered: Vec<ProgramCache>,
}

impl KeyPrograms {
    pub fn new(exprs: &[Expr], schema: &Arc<Schema>) -> Self {
        Self {
            ordered: exprs.iter().map(|_| ProgramCache::default()).collect(),
            schema: schema.clone(),
            shareable: exprs.len() > 1
                && exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(schema))),
            shared: ProgramCache::default(),
        }
    }

    pub fn with_pool(mut self, pool: Option<&Arc<MemoryPool>>) -> Self {
        self.shared.set_pool(pool);
        for value in &mut self.ordered {
            value.set_pool(pool);
        }
        self
    }

    // Incremental consumers never need a multi-output program. Bulk consumers
    // can skip compiling individual keys when the shared program is usable.
    fn shared(&self, exprs: &[Expr]) -> exn::Result<Option<&CompiledProgram>, ExecError> {
        if !self.shareable {
            return Ok(None);
        }
        self.shared.get(exprs, || {
            ExprCompiler::compile_arc(exprs, self.schema.clone(), None)
                .ok()
                .filter(CompiledProgram::is_infallible)
        })
    }

    pub fn eval(&self, exprs: &[Expr], batch: &RowVector) -> exn::Result<Vec<Vector>, ExecError> {
        if let Some(result) = self.shared(exprs)?.and_then(|p| p.try_eval_trusted(batch)) {
            return result;
        }
        exprs
            .iter()
            .enumerate()
            .map(|(i, e)| self.eval_one(i, e, batch))
            .collect()
    }

    /// Build concatenates batches one key at a time. Only transpose this loop
    /// when every input satisfies the shared program's infallibility proof.
    pub(crate) fn shared_for_batches(
        &self,
        exprs: &[Expr],
        batches: &[RowVector],
    ) -> exn::Result<Option<&CompiledProgram>, ExecError> {
        Ok(self
            .shared(exprs)?
            .filter(|p| batches.iter().all(|b| p.matches_batch_schema(b))))
    }

    fn single(&self, i: usize, expr: &Expr) -> exn::Result<Option<&CompiledProgram>, ExecError> {
        let exprs = std::slice::from_ref(expr);
        self.ordered[i].get(exprs, || {
            ExprCompiler::compile_arc(exprs, self.schema.clone(), None).ok()
        })
    }

    /// A later matcher must wait until earlier fallible keys have been
    /// evaluated across the entire buffered build, not just its first batch.
    pub fn prepare(&self, exprs: &[Expr]) -> exn::Result<(), ExecError> {
        if self.shared(exprs)?.is_none() {
            for (i, expr) in exprs.iter().enumerate() {
                self.single(i, expr)?;
                if !goose_function::expr_is_infallible(expr, Some(&self.schema)) {
                    break;
                }
            }
        }
        Ok(())
    }

    pub fn eval_one(
        &self,
        i: usize,
        expr: &Expr,
        batch: &RowVector,
    ) -> exn::Result<Vector, ExecError> {
        self.single(i, expr)?
            .and_then(|p| p.try_eval_one_trusted(batch, batch.selection.as_ref()))
            .unwrap_or_else(|| eval_expr(expr, batch))
    }
}

#[derive(Default)]
pub struct PreparedValue(pub ProgramCache);

impl PreparedValue {
    pub fn new(pool: Option<&Arc<MemoryPool>>) -> Self {
        let mut prepared = Self::default();
        prepared.0.set_pool(pool);
        prepared
    }

    #[cfg(feature = "test-utils")]
    pub fn compiled(&self) -> Option<&CompiledProgram> {
        self.0.program.get().and_then(Option::as_ref)
    }

    pub fn eval(
        &self,
        expr: &Expr,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, ExecError> {
        self.eval_inner(expr, batch, active, false)
    }

    pub(crate) fn eval_preserving_dictionaries(
        &self,
        expr: &Expr,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, ExecError> {
        self.eval_inner(expr, batch, active, true)
    }

    fn eval_inner(
        &self,
        expr: &Expr,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
        preserve_dictionaries: bool,
    ) -> exn::Result<Vector, ExecError> {
        self.0
            .get(std::slice::from_ref(expr), || {
                ExprCompiler::compile_arc(std::slice::from_ref(expr), batch.schema.clone(), None)
                    .ok()
            })?
            .and_then(|p| {
                if preserve_dictionaries {
                    p.try_eval_one_preserving_dictionaries(batch, active)
                } else {
                    p.try_eval_one_trusted(batch, active)
                }
            })
            .unwrap_or_else(|| crate::expr_eval::eval_expr_with_active(expr, batch, active))
    }
}

#[derive(Default)]
pub struct PreparedFilter(ProgramCache);

impl PreparedFilter {
    pub fn new(pool: Option<&Arc<MemoryPool>>) -> Self {
        let mut prepared = Self::default();
        prepared.0.set_pool(pool);
        prepared
    }

    pub fn eval(
        &self,
        expr: &Expr,
        batch: &RowVector,
    ) -> exn::Result<SelectivityVector, ExecError> {
        self.0
            .get(std::slice::from_ref(expr), || {
                ExprCompiler::compile_filter_arc(expr, batch.schema.clone(), None).ok()
            })?
            .and_then(|p| p.try_eval_filter_trusted(batch, batch.selection.as_ref()))
            .unwrap_or_else(|| eval_filter(expr, batch))
    }
}

/// Shared by all writers of one exchange. The partitioning owns the expressions.
pub struct CompiledPartitioning<'a> {
    partitioning: &'a Partitioning,
    pool: Option<Arc<MemoryPool>>,
    null_key_tracker: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub keys: Vec<PreparedValue>,
}

impl<'a> CompiledPartitioning<'a> {
    pub fn new(partitioning: &'a Partitioning) -> Self {
        Self {
            partitioning,
            pool: None,
            null_key_tracker: None,
            keys: match partitioning {
                Partitioning::Hash(exprs, _) => {
                    exprs.iter().map(|_| PreparedValue::default()).collect()
                }
                _ => Vec::new(),
            },
        }
    }

    pub fn with_pool(mut self, pool: Option<&Arc<MemoryPool>>) -> Self {
        self.pool = pool.cloned();
        for key in &mut self.keys {
            key.0.set_pool(pool);
        }
        self
    }

    /// Attaches an atomic flag set to `true` if any active row evaluates to NULL on hash key 0.
    pub fn with_null_key_tracker(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.null_key_tracker = Some(flag);
        self
    }

    fn record_null_key(&self, key: &Vector, selection: Option<&goose_vector::SelectivityVector>) {
        if let Some(flag) = &self.null_key_tracker
            && !flag.load(Ordering::Relaxed)
            && vector_has_null_active(key, selection)
        {
            flag.store(true, Ordering::Release);
        }
    }

    pub fn partition_batch_compiled(
        &self,
        batch: RowVector,
        n: usize,
        rr: &AtomicUsize,
        check: CheckCancelled<'_>,
    ) -> exn::Result<Vec<(usize, RowVector)>, ExecError> {
        let mut out = Vec::new();
        self.scatter_batch_compiled(batch, n, rr, 0, check, |bucket, rows| {
            out.push((bucket, rows));
            Ok(())
        })?;
        Ok(out)
    }

    pub fn scatter_batch_compiled(
        &self,
        batch: RowVector,
        n: usize,
        rr: &AtomicUsize,
        prepaid: usize,
        check: CheckCancelled<'_>,
        emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        scatter(
            batch,
            self.partitioning,
            Some((self, prepaid)),
            n,
            rr,
            check,
            emit,
        )
    }
}

/// Scatters a `RowVector` into `num_partitions` buckets according to `Partitioning`
/// using vectorized column hashing + `RowVector::take`.
pub fn partition_batch(
    batch: RowVector,
    partitioning: &Partitioning,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
) -> exn::Result<Vec<(usize, RowVector)>, ExecError> {
    let mut out = Vec::new();
    scatter_batch(
        batch,
        partitioning,
        num_partitions,
        rr_counter,
        |bucket, rows| {
            out.push((bucket, rows));
            Ok(())
        },
    )?;
    Ok(out)
}

/// Supply each shard to its consumer before gathering the next one.
pub fn scatter_batch(
    batch: RowVector,
    partitioning: &Partitioning,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
    emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    scatter(
        batch,
        partitioning,
        None,
        num_partitions,
        rr_counter,
        &|| Ok(()),
        emit,
    )
}

pub fn scatter(
    batch: RowVector,
    partitioning: &Partitioning,
    compiled: Option<(&CompiledPartitioning<'_>, usize)>,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
    check: CheckCancelled<'_>,
    mut emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    if batch.active_rows() == 0 {
        return Ok(());
    }
    let exprs = match partitioning {
        Partitioning::Single => return emit(0, batch.into_compact()),
        Partitioning::RoundRobin(n) => {
            let target =
                rr_counter.fetch_add(1, Ordering::Relaxed) % (*n).min(num_partitions).max(1);
            return emit(target, batch.into_compact());
        }
        Partitioning::Broadcast => {
            let batch = batch.into_compact();
            for bucket in 0..num_partitions {
                emit(bucket, batch.clone())?;
            }
            return Ok(());
        }
        Partitioning::Hash(exprs, _) if num_partitions <= 1 || exprs.is_empty() => {
            if let Some(first) = exprs.first()
                && let Some((program, _)) = compiled
                && program.null_key_tracker.is_some()
            {
                let key = program.keys[0].eval(first, &batch, batch.selection.as_ref())?;
                program.record_null_key(&key, batch.selection.as_ref());
            }
            return emit(0, batch.into_compact());
        }
        Partitioning::Hash(exprs, _) => exprs,
    };
    let prepaid = compiled.map_or(0, |(_, bytes)| bytes);
    let compiled = compiled.map(|(program, _)| program);
    let pool = compiled
        .and_then(|c| c.pool.as_ref())
        .filter(|p| p.is_bounded());
    let rows = batch.active_rows();
    let sparse = rows != batch.num_rows;
    let selection = rows.saturating_mul(size_of::<u32>());
    let indices = |input: &RowVector| {
        let mut indices = Vec::with_capacity(rows);
        indices.extend(input.active_indices().map(|row| row as u32));
        indices
    };
    // Keep the compact input charged while either scatter path uses it.
    let mut compact = MemoryReservation::new(pool.cloned(), "Exchange selected input");
    let mut dense = None;
    let mut prepare = || -> exn::Result<_, ExecError> {
        if sparse && exprs.iter().any(|e| !matches!(e, Expr::Column { .. })) {
            let mut charge = MemoryReservation::new(pool.cloned(), "Exchange selection");
            if pool.is_some() {
                charge.try_grow(selection.saturating_sub(prepaid))?;
            }
            let indices = indices(&batch);
            dense = Some(
                if let Some(pool) = pool
                    && prepaid == 0
                {
                    let scope = pool.enter_eval_memory_scope();
                    let columns = (0..batch.columns.len()).collect::<Vec<_>>();
                    let dense = batch
                        .gather_selected(&columns, &indices)
                        .map_err(ExecError::from_vector)?;
                    compact.absorb_eval_scope(scope, goose_vector::eval_memory::held_bytes())?;
                    dense
                } else {
                    batch.take(&indices)
                },
            );
        }
        let batch = dense.as_ref().unwrap_or(&batch);
        let sparse = rows != batch.num_rows;
        let mut workspace = MemoryReservation::new(pool.cloned(), "Exchange scatter");
        if pool.is_some() {
            let needed = rows
                .saturating_mul(size_of::<u64>() + size_of::<u32>())
                .saturating_add(num_partitions.saturating_mul(size_of::<u32>()))
                .saturating_add(if sparse { selection } else { 0 });
            workspace.try_grow(needed.saturating_sub(prepaid))?;
        }
        let selected = sparse.then(|| indices(batch));
        let mut hashes = vec![0u64; batch.active_rows()];
        for (idx, expr) in exprs.iter().enumerate() {
            let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
            let column = match compiled {
                Some(c) => c.keys[idx].eval(expr, batch, batch.selection.as_ref())?,
                None => eval_expr(expr, batch)?,
            };
            let gathered;
            let column = if let Some(rows) = &selected {
                gathered = if pool.is_some() && prepaid == 0 {
                    column
                        .gather_with_indices(rows, &mut None)
                        .map_err(ExecError::from_vector)?
                } else {
                    column.take_shared(rows)
                };
                &gathered
            } else {
                &column
            };
            if idx == 0
                && let Some(c) = compiled
            {
                c.record_null_key(column, None);
            }
            goose_function::hash_key_column(column, &mut hashes, idx, exprs.len());
        }
        Ok((workspace, selected, hashes))
    };
    let (mut workspace, selected, hashes) = match (prepare(), pool, compiled) {
        (Err(err), Some(pool), Some(compiled)) if err.code == ErrorCode::MemoryLimitExceeded => {
            // Sparse computed keys may fit only on the compact input. For
            // nearly dense selections the gather itself can crowd out keys.
            // Sibling operators on the same worker may still be holding memory that
            // the spill arbiter can reclaim, so retry admission through it before failing.
            let bounded = |input: &RowVector| {
                pool.spill_arbiter.retry(
                    || prepare_bounded(input, compiled, pool, prepaid, check),
                    check,
                )
            };
            let plan = match bounded(dense.as_ref().unwrap_or(&batch)) {
                Err(err) if dense.is_some() && err.code == ErrorCode::MemoryLimitExceeded => {
                    drop((dense.take(), compact));
                    bounded(&batch)?
                }
                result => result?,
            };
            let input = dense.as_ref().unwrap_or(&batch);
            return scatter_bounded(input, plan, num_partitions, check, emit);
        }
        (result, _, _) => result?,
    };
    let batch = dense.unwrap_or(batch);
    let n = num_partitions;
    let mask = n.is_power_of_two().then_some(n - 1);
    let bucket_of = |h: u64| match mask {
        Some(m) => h as usize & m,
        None => h as usize % n,
    };
    let mut ends = vec![0u32; n];
    for &h in &hashes {
        ends[bucket_of(h)] += 1;
    }
    let first = bucket_of(hashes[0]);
    if ends[first] as usize == hashes.len() {
        let shard = match selected {
            Some(indices) => batch.take(&indices),
            None => batch.into_compact(),
        };
        drop((hashes, ends, workspace));
        return emit(first, shard);
    }
    let mut start = 0;
    for count in &mut ends {
        let end = start + *count;
        *count = start;
        start = end;
    }
    let mut permutation = vec![0u32; hashes.len()];
    for (row, h) in hashes.into_iter().enumerate() {
        let end = &mut ends[bucket_of(h)];
        permutation[*end as usize] = selected.as_ref().map_or(row as u32, |indices| indices[row]);
        *end += 1;
    }
    drop(selected);
    // The sink can now reuse the hash and selection workspace.
    if pool.is_some() {
        let live = rows.saturating_add(n).saturating_mul(size_of::<u32>());
        workspace.shrink(
            workspace
                .bytes()
                .saturating_sub(live.saturating_sub(prepaid)),
        );
    }
    let non_empty_buckets = {
        let mut prev = 0usize;
        let mut count = 0usize;
        for &end in &ends {
            let end = end as usize;
            if prev < end {
                count += 1;
            }
            prev = end;
        }
        count
    };
    let all_contiguous = {
        let mut prev = 0usize;
        let mut ok = true;
        for &end in &ends {
            let end = end as usize;
            if prev < end {
                let len = end - prev;
                if permutation[end - 1] - permutation[prev] != (len - 1) as u32 {
                    ok = false;
                    break;
                }
            }
            prev = end;
        }
        ok
    };
    if all_contiguous {
        let mut start = 0;
        for (bucket, end) in ends.into_iter().enumerate() {
            let end = end as usize;
            if start < end {
                let base = permutation[start] as usize;
                emit(bucket, batch.slice(base, end - start))?;
            }
            start = end;
        }
        return Ok(());
    }
    // Materialize the permuted batch once when multiple non-empty buckets would otherwise
    // perform `B` separate column-wide `take_shared` allocations, then hand each bucket a
    // zero-copy slice of the contiguous permuted layout.
    let mut permuted_charge = MemoryReservation::new(pool.cloned(), "Exchange permuted batch");
    let use_single_gather = non_empty_buckets >= 2
        && (pool.is_none()
            || permuted_charge
                .try_grow(batch.decoded_bytes().saturating_sub(prepaid))
                .is_ok());
    if use_single_gather {
        let permuted = batch.take_shared(&permutation);
        drop((permutation, batch, workspace));
        let mut start = 0;
        for (bucket, end) in ends.into_iter().enumerate() {
            let end = end as usize;
            if start < end {
                emit(bucket, permuted.slice(start, end - start))?;
            }
            start = end;
        }
        return Ok(());
    }
    let mut start = 0;
    for (bucket, end) in ends.into_iter().enumerate() {
        let end = end as usize;
        if start < end {
            let len = end - start;
            let shard = if permutation[end - 1] - permutation[start] == (len - 1) as u32 {
                batch.slice(permutation[start] as usize, len)
            } else {
                batch.take_shared(&permutation[start..end])
            };
            emit(bucket, shard)?;
        }
        start = end;
    }
    Ok(())
}

struct BoundedScatter {
    keys: Vec<Vector>,
    gather_capacity: Option<usize>,
    bucket_ids: Option<Vec<u16>>,
    non_empty_buckets: Vec<u64>,
    _charge: MemoryReservation,
}

// Evaluate every key in expression order and admit the gather list before
// publication. Only this phase can be retried on a different representation.
fn prepare_bounded(
    batch: &RowVector,
    compiled: &CompiledPartitioning<'_>,
    pool: &Arc<MemoryPool>,
    prepaid: usize,
    check: CheckCancelled<'_>,
) -> exn::Result<BoundedScatter, ExecError> {
    let Partitioning::Hash(exprs, partitions) = compiled.partitioning else {
        unreachable!("only hash partitioning needs bounded scatter");
    };
    check()?;
    let mut charge = MemoryReservation::new(Some(pool.clone()), "Exchange scatter");
    let scope = pool.enter_eval_memory_scope();
    let keys = exprs
        .iter()
        .enumerate()
        .map(|(i, expr)| compiled.keys[i].eval(expr, batch, batch.selection.as_ref()))
        .collect::<exn::Result<Vec<_>, _>>()?;
    if let Some(first) = keys.first() {
        compiled.record_null_key(first, batch.selection.as_ref());
    }
    charge.absorb_eval_scope(scope, goose_vector::eval_memory::held_bytes())?;
    let active_rows = batch.active_rows();
    let gather_capacity = if active_rows == batch.num_rows
        && keys.iter().all(|v| matches!(v, Vector::Constant(_)))
    {
        None
    } else {
        let capacity = ((pool.available_bytes() / 2).saturating_add(prepaid) / size_of::<u32>())
            .clamp(1, active_rows);
        charge.try_grow((capacity * size_of::<u32>()).saturating_sub(prepaid))?;
        Some(capacity)
    };
    let mut bucket_ids = None;
    let mut non_empty_buckets = Vec::new();
    if gather_capacity.is_some()
        && *partitions <= usize::from(u16::MAX)
        && active_rows > 0
        && charge
            .try_grow(active_rows.saturating_mul(size_of::<u16>()))
            .is_ok()
    {
        let n = (*partitions).max(1);
        let mask = n.is_power_of_two().then_some(n - 1);
        let mut ids = Vec::with_capacity(active_rows);
        let mut mask_bits = vec![0u64; n.div_ceil(64)];
        for (offset, row) in batch.active_indices().enumerate() {
            if offset != 0 && offset.is_multiple_of(1024) {
                check()?;
            }
            let h = goose_function::hash_key_row(&keys, row);
            let b = match mask {
                Some(m) => h as usize & m,
                None => h as usize % n,
            };
            ids.push(b as u16);
            mask_bits[b >> 6] |= 1u64 << (b & 63);
        }
        bucket_ids = Some(ids);
        non_empty_buckets = mask_bits;
    }
    Ok(BoundedScatter {
        keys,
        gather_capacity,
        bucket_ids,
        non_empty_buckets,
        _charge: charge,
    })
}

// Visiting buckets in order keeps local concatenation and each shuffle
// stream stable across chunk sizes. Every sink error is terminal.
fn scatter_bounded(
    batch: &RowVector,
    plan: BoundedScatter,
    partitions: usize,
    check: CheckCancelled<'_>,
    mut emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let mask = partitions.is_power_of_two().then_some(partitions - 1);
    let bucket_of = |row| {
        let h = goose_function::hash_key_row(&plan.keys, row);
        match mask {
            Some(m) => h as usize & m,
            None => h as usize % partitions,
        }
    };
    let Some(capacity) = plan.gather_capacity else {
        return emit(bucket_of(0), batch.clone().into_compact());
    };
    let mut indices = Vec::with_capacity(capacity);
    if let Some(bucket_ids) = &plan.bucket_ids {
        // Check if `partitions` passed at scatter time matches the partition count hashed
        // during `prepare_bounded`. If so, reuse the single-pass `bucket_ids` table (`O(N)`
        // hashing instead of `O(B * N)`).
        let exact_buckets = plan.non_empty_buckets.len() == partitions.div_ceil(64)
            && bucket_ids.iter().all(|&b| (b as usize) < partitions);
        if exact_buckets {
            for bucket in 0..partitions {
                if (plan.non_empty_buckets[bucket >> 6] & (1u64 << (bucket & 63))) == 0 {
                    continue;
                }
                check()?;
                for (offset, (row, &b)) in batch.active_indices().zip(bucket_ids.iter()).enumerate()
                {
                    if offset != 0 && offset.is_multiple_of(4096) {
                        check()?;
                    }
                    if usize::from(b) == bucket {
                        indices.push(row as u32);
                        if indices.len() == capacity {
                            emit(bucket, batch.take_shared(&indices))?;
                            indices.clear();
                        }
                    }
                }
                if !indices.is_empty() {
                    emit(bucket, batch.take_shared(&indices))?;
                    indices.clear();
                }
            }
            return Ok(());
        }
    }
    for bucket in 0..partitions {
        check()?;
        for (offset, row) in batch.active_indices().enumerate() {
            if offset != 0 && offset.is_multiple_of(1024) {
                check()?;
            }
            if bucket_of(row) == bucket {
                indices.push(row as u32);
                if indices.len() == capacity {
                    emit(bucket, batch.take_shared(&indices))?;
                    indices.clear();
                }
            }
        }
        if !indices.is_empty() {
            emit(bucket, batch.take_shared(&indices))?;
            indices.clear();
        }
    }
    Ok(())
}

/// Returns `true` if `vec` contains any NULL value among its active rows.
pub(crate) fn vector_has_null_active(
    vec: &Vector,
    selection: Option<&goose_vector::SelectivityVector>,
) -> bool {
    let active = selection.map_or(vec.len(), goose_vector::SelectivityVector::active_count);
    if active == 0 {
        return false;
    }
    if vec.data_type() == goose_ir::DataType::Null {
        return true;
    }
    match vec {
        Vector::Constant(c) => c.value().is_null(),
        Vector::Flat(f) => match f.nulls() {
            None => false,
            Some(valid) => match selection {
                None => !valid.all_set(),
                Some(sel) => sel.iter_selected().any(|row| !valid.is_set(row)),
            },
        },
        Vector::Dictionary(d) => {
            if d.nulls.is_none() && d.values.nulls().is_none() {
                return false;
            }
            match selection {
                None => (0..vec.len()).any(|row| vec.is_null(row)),
                Some(sel) => sel.iter_selected().any(|row| vec.is_null(row)),
            }
        }
    }
}
