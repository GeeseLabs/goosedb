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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_function::BinaryOpEntry;
use goose_function::FuncRegistry;
use goose_function::ScalarFuncEntry;
use goose_function::select_boolean;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UnaryOp;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::ExecError;
use crate::expr_compile::case;
use crate::expr_compile::dag::DagBlock;
use crate::expr_compile::dag::DagNode;
use crate::expr_compile::dag::Op;
use crate::expr_compile::dag::binary as lookup_binary;
use crate::expr_compile::prepare::resolve_active;

pub type Value = Vector;
pub(crate) type Mask<'a> = Option<&'a SelectivityVector>;

#[derive(Clone, Copy)]
pub struct Frame<'a> {
    pub(crate) udfs: Option<super::external::Slots<'a>>,
    pub batch: &'a RowVector,
    pub slots: Option<&'a [usize]>,
    pub preserve_dictionaries: bool,
}

impl<'a> Frame<'a> {
    pub fn new(batch: &'a RowVector) -> Self {
        Self {
            batch,
            slots: None,
            preserve_dictionaries: false,
            udfs: None,
        }
    }

    pub(crate) fn index(self, slot: usize) -> usize {
        self.slots
            .map_or(slot, |s| s.binary_search(&slot).expect("projected slot"))
    }

    pub(crate) fn column(self, slot: usize) -> &'a Value {
        self.batch.column(self.index(slot))
    }
}

pub(crate) fn literal_vector(value: &ScalarValue, len: usize) -> exn::Result<Vector, ExecError> {
    let bytes = match value {
        ScalarValue::Utf8(s) => s.len(),
        ScalarValue::Binary(b) => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    };
    goose_vector::eval_memory::try_reserve_eval_bytes(bytes).map_err(ExecError::from_vector)?;
    Ok(Vector::new_constant(value.clone(), len))
}

struct TryRecovery {
    parts: Vec<Vector>,
    order: Vec<u32>,
    written: u32,
}

impl TryRecovery {
    fn new(num_rows: usize) -> Self {
        Self {
            parts: Vec::new(),
            order: vec![u32::MAX; num_rows],
            written: 0,
        }
    }

    fn push(&mut self, rows: &[u32], values: Vector) {
        for &row in rows {
            self.order[row as usize] = self.written;
            self.written += 1;
        }
        self.parts.push(values);
    }

    fn finish(mut self, ty: &DataType) -> exn::Result<Vector, ExecError> {
        let n = self.order.len();
        if self.parts.is_empty() {
            return Ok(Vector::new_null(ty.clone(), n));
        }
        if self.parts.len() == 1 && self.written as usize == n {
            return Ok(self.parts.pop().unwrap());
        }
        if self.written as usize != n {
            self.parts.push(Vector::new_null(ty.clone(), 1));
            for slot in &mut self.order {
                if *slot == u32::MAX {
                    *slot = self.written;
                }
            }
        }
        case::assemble_case(ty, &self.parts, &self.order)
    }
}

pub(crate) fn widen_column(input: &Value, ty: &DataType) -> exn::Result<Value, ExecError> {
    let DataType::Decimal(precision, scale) = *ty else {
        return Ok(input.clone());
    };
    Ok(match input {
        Vector::Flat(FlatVector::Int64 { values, nulls }) => {
            goose_vector::eval_memory::try_reserve_eval_bytes(
                values.len().saturating_mul(size_of::<i128>()),
            )
            .map_err(ExecError::from_vector)?;
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_fn(values.len(), |i| i128::from(values[i])),
                precision,
                scale,
                nulls: nulls.clone(),
            })
        }
        Vector::Constant(c) => match *c.value() {
            ScalarValue::Int64(v) => Vector::new_constant(
                ScalarValue::Decimal128(i128::from(v), precision, scale),
                c.len,
            ),
            ScalarValue::Null(DataType::Int64) => Vector::new_null(ty.clone(), c.len),
            _ => input.clone(),
        },
        Vector::Dictionary(d) if d.values.data_type() == DataType::Int64 => {
            let widened = widen_column(&d.values.to_vector(), ty)?;
            Vector::from_dictionary(d.indices.clone(), widened, d.nulls.clone())
                .map_err(ExecError::from_vector)?
        }
        _ => input.clone(),
    })
}

pub fn bitmap_bytes(len: usize) -> usize {
    len.div_ceil(64) * size_of::<u64>()
}

pub fn selection_alloc(sel: &SelectivityVector) -> Option<(usize, usize)> {
    let mut info = None;
    sel.visit_allocations(|ptr, n| {
        if info.is_none() {
            info = Some((ptr, n));
        }
    });
    info
}

pub fn binary(
    entry: &BinaryOpEntry,
    l: &Vector,
    r: &Vector,
    active: Mask<'_>,
    ty: &DataType,
) -> exn::Result<Vector, ExecError> {
    (entry.eval)(entry.op, l, r, active, ty).map_err(ExecError::from_function)
}

fn logical_decode_bytes(v: &Vector, bits: usize) -> usize {
    match v {
        Vector::Constant(c) => bits * (1 + usize::from(c.value().is_null())),
        _ => v.dictionary_decode_bytes(bits),
    }
}

pub fn scalar(
    entry: &ScalarFuncEntry,
    args: &[Value],
    active: Mask<'_>,
    ty: &DataType,
    n: usize,
    preserve_dictionaries: bool,
) -> exn::Result<Vector, ExecError> {
    let refs: Vec<_> = args.iter().collect();
    if let [Vector::Dictionary(dict), rest @ ..] = refs.as_slice()
        && let Some(out) = if preserve_dictionaries {
            entry.eval_dictionary_any_density(dict, rest, active, ty)
        } else {
            entry.eval_dictionary(dict, rest, active, ty)
        }
        .map_err(ExecError::from_function)?
    {
        return Ok(out);
    }
    // Only kernels which materialize dictionary lanes need decode scratch.
    // LENGTH and case conversion read the original lanes even on dense fallback.
    let mut decoded = EvalScratchGuard::default();
    if goose_vector::eval_memory::is_active()
        && !active.is_some_and(SelectivityVector::is_empty_selection)
    {
        let flatten = match entry.func {
            ScalarFunc::Hex | ScalarFunc::Round => true,
            ScalarFunc::Abs => !ty.is_unsigned_integer(),
            ScalarFunc::ExtractYear => active.is_none() && refs[0].data_type() == DataType::Date32,
            ScalarFunc::ParseJson | ScalarFunc::TryParseJson => {
                refs[0].data_type() == DataType::Utf8 && refs[0].broadcast_value().is_none()
            }
            ScalarFunc::VariantTypeof
            | ScalarFunc::ArrayLength
            | ScalarFunc::ObjectKeys
            | ScalarFunc::IsNullValue => refs[0].broadcast_value().is_none(),
            _ => false,
        };
        if flatten {
            for input in &refs {
                decoded
                    .try_reserve_additional(input.dictionary_decode_bytes(bitmap_bytes(n)))
                    .map_err(ExecError::from_vector)?;
            }
        }
    }
    // String kernels can apply a selection internally. Defer that step for
    // broadcasts until the scalar result tells us whether codes are needed.
    let variable_mask = ty.is_variable_width()
        && entry.func != ScalarFunc::NullIf
        && active.is_some_and(|m| !m.is_all_selected() && !m.is_empty_selection());
    let defer_mask = variable_mask
        && *ty != DataType::Variant
        && refs.iter().all(|v| matches!(v, Vector::Constant(_)));
    let kernel_active = if defer_mask { None } else { active };
    let mut out = (entry.eval)(&refs, kernel_active, ty, n).map_err(ExecError::from_function)?;
    let apply_mask = match &out {
        Vector::Constant(c) => !c.value().is_null(),
        _ => defer_mask,
    };
    if apply_mask {
        if variable_mask {
            goose_vector::eval_memory::try_reserve_eval_bytes(out.cast_workspace(ty, true))
                .map_err(ExecError::from_vector)?;
        }
        out = out
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(ExecError::from_vector)?;
    }
    Ok(out)
}

pub(crate) struct EvalRollback {
    pub(crate) mark: usize,
    pub(crate) armed: bool,
}

impl EvalRollback {
    pub(crate) fn enter() -> Self {
        Self {
            mark: goose_vector::eval_memory::held_bytes(),
            armed: goose_vector::eval_memory::is_active(),
        }
    }

    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for EvalRollback {
    fn drop(&mut self) {
        if self.armed {
            let now = goose_vector::eval_memory::held_bytes();
            goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(self.mark));
        }
    }
}

#[derive(Default)]
struct SlotCharge {
    allocs: Vec<usize>,
    orphan: usize,
    scratch: EvalScratchGuard,
}

pub struct LiveAllocations {
    external: HashSet<usize>,
    // Allocation id -> (number of live slots, share of the original charge).
    live: HashMap<usize, (usize, usize)>,
    scratch: EvalScratchGuard,
}

impl LiveAllocations {
    // Include hash table control bytes, load factor and power-of-two rounding.
    fn table_bytes<T>(entries: usize) -> usize {
        if entries == 0 {
            return 0;
        }
        let buckets = (entries * 8).div_ceil(7).max(4).next_power_of_two();
        buckets * (size_of::<T>() + 1) + 16
    }

    pub fn new(
        frame: Frame<'_>,
        used_slots: &[usize],
        active: Mask<'_>,
    ) -> exn::Result<Self, ExecError> {
        let mask = active.and_then(SelectivityVector::bitmap);
        let mut count = usize::from(mask.is_some());
        for &slot in used_slots {
            frame.column(slot).visit_allocations(&mut |_, _| count += 1);
        }
        let mut scratch = EvalScratchGuard::default();
        scratch
            .try_reserve_total(Self::table_bytes::<usize>(count))
            .map_err(ExecError::from_vector)?;
        let mut external = HashSet::with_capacity(count);
        if let Some(mask) = mask {
            mask.visit_allocation(&mut |id, _| {
                external.insert(id);
            });
        }
        for &slot in used_slots {
            frame.column(slot).visit_allocations(&mut |id, _| {
                external.insert(id);
            });
        }
        Ok(Self {
            external,
            live: HashMap::new(),
            scratch,
        })
    }

    fn retain(
        &mut self,
        value: &Vector,
        mut delta: usize,
        fixed: Option<EvalScratchGuard>,
    ) -> exn::Result<SlotCharge, ExecError> {
        let mut charge = SlotCharge::default();
        let outer = std::ptr::from_ref(value) as usize;
        if self.external.contains(&outer) {
            charge.orphan = delta;
            return Ok(charge);
        }
        let mut count = 0;
        value.visit_allocations(&mut |id, _| {
            if id != outer && !self.external.contains(&id) {
                count += 1;
            }
        });
        let mut temp = EvalScratchGuard::default();
        temp.try_reserve_total(
            Self::table_bytes::<usize>(count) + count * size_of::<(usize, usize)>(),
        )
        .map_err(ExecError::from_vector)?;
        charge
            .scratch
            .try_reserve_total(count * size_of::<usize>())
            .map_err(ExecError::from_vector)?;
        charge.allocs.reserve_exact(count);
        let mut new = Vec::with_capacity(count);
        let mut seen = HashSet::with_capacity(count);
        value.visit_allocations(&mut |id, bytes| {
            if id == outer || self.external.contains(&id) || !seen.insert(id) {
                return;
            }
            charge.allocs.push(id);
            if let Some((refs, _)) = self.live.get_mut(&id) {
                *refs += 1;
            } else {
                new.push((id, bytes));
            }
        });
        // Only transfer the portion of the fixed-width workspace that became
        // new storage. Aliases and buffers metered by their builders already
        // have an owner.
        if let Some(mut fixed) = fixed {
            let bytes = new
                .iter()
                .fold(0usize, |sum, (_, n)| sum.saturating_add(*n));
            fixed
                .try_resize(bytes.saturating_sub(delta))
                .map_err(ExecError::from_vector)?;
            fixed.transfer_to_scope();
            delta = delta.max(bytes);
        }
        // Assign rounding residue to the largest buffer, never to a tiny shared index.
        if let Some(&(largest, _)) = new.iter().max_by_key(|(_, bytes)| *bytes) {
            let capacity = self.live.len() + new.len();
            if capacity > self.live.capacity() {
                self.scratch
                    .try_reserve_total(
                        Self::table_bytes::<usize>(self.external.capacity())
                            + Self::table_bytes::<(usize, usize, usize)>(capacity),
                    )
                    .map_err(ExecError::from_vector)?;
                self.live.reserve(new.len());
            }
            let total = new
                .iter()
                .map(|&(_, bytes)| bytes as u128)
                .sum::<u128>()
                .max(1);
            let mut remaining = delta;
            for (id, bytes) in new {
                let share = (delta as u128 * bytes as u128 / total) as usize;
                remaining -= share;
                self.live.insert(id, (1, share));
            }
            self.live.get_mut(&largest).unwrap().1 += remaining;
        } else {
            charge.orphan = delta;
        }
        Ok(charge)
    }

    fn release(&mut self, charge: SlotCharge) -> usize {
        let mut freed = charge.orphan;
        for id in charge.allocs {
            let (refs, _) = self.live.get_mut(&id).unwrap();
            *refs -= 1;
            if *refs == 0 {
                freed += self.live.remove(&id).unwrap().1;
            }
        }
        freed
    }
}

struct Slot {
    remaining: u32,
    value: Option<Value>,
    charge: SlotCharge,
}

impl Slot {
    fn consume(&mut self) -> Value {
        self.remaining -= 1;
        if self.remaining == 0 {
            self.value.take().unwrap()
        } else {
            self.value.as_ref().unwrap().clone()
        }
    }
}

impl DagBlock {
    pub fn eval(
        &self,
        batch: &RowVector,
        active: Mask<'_>,
        preserve_dictionaries: bool,
    ) -> exn::Result<Vec<Value>, ExecError> {
        self.eval_with_slots(batch, active, preserve_dictionaries, None)
    }

    pub(crate) fn eval_with_slots(
        &self,
        batch: &RowVector,
        active: Mask<'_>,
        preserve_dictionaries: bool,
        udfs: Option<super::external::Slots<'_>>,
    ) -> exn::Result<Vec<Value>, ExecError> {
        let effective = resolve_active(batch, active)?;
        let result = self.run(
            Frame {
                udfs,
                batch,
                slots: None,
                preserve_dictionaries,
            },
            effective.as_deref(),
        );
        // Slots borrow the resolved mask. An intersection is owned by this
        // invocation and survives only if an output shares its validity.
        if goose_vector::eval_memory::is_active()
            && let Some(Cow::Owned(mask)) = effective
            && let Some((ptr, bytes)) = selection_alloc(&mask)
        {
            let mut retained = false;
            if let Ok(columns) = &result {
                for column in columns {
                    column.visit_allocations(&mut |id, _| retained |= id == ptr);
                }
            }
            if !retained {
                drop(mask);
                goose_vector::eval_memory::release_eval_bytes(bytes);
            }
        }
        result
    }

    pub(crate) fn one(
        &self,
        batch: &RowVector,
        active: Mask<'_>,
        preserve_dictionaries: bool,
    ) -> exn::Result<Value, ExecError> {
        Ok(self
            .eval(batch, active, preserve_dictionaries)?
            .pop()
            .expect("single expression block"))
    }

    pub fn value(&self, frame: Frame<'_>, active: Mask<'_>) -> exn::Result<Value, ExecError> {
        Ok(self
            .run(frame, active)?
            .pop()
            .expect("single expression block"))
    }

    #[stacksafe::stacksafe]
    pub(crate) fn run(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
    ) -> exn::Result<Vec<Value>, ExecError> {
        // Declared before `slots`/`args` so on any error return, `slots` and `args` drop
        // first and `rollback` releases all bytes reserved by this failed invocation.
        let mut rollback = EvalRollback::enter();
        let mut slots: Vec<Slot> = Vec::with_capacity(self.nodes.len());
        let mut args = Vec::new();
        // Leaf-only blocks whose every node feeds an output never retire an
        // intermediate slot, so tracking live allocations would only charge
        // scratch overhead without ever freeing bytes mid-run.
        let needs_live_tracking = rollback.armed
            && self.nodes.iter().any(|n| {
                !n.inputs.is_empty()
                    || n.uses == 0
                    || matches!(n.op.as_ref(), Op::ShortPrefixIn(..))
            });
        let mut allocations = needs_live_tracking
            .then(|| LiveAllocations::new(frame, &self.used_slots, active))
            .transpose()?;
        for node in &self.nodes {
            for &id in &node.inputs {
                args.push(slots[id].consume());
            }
            let before = goose_vector::eval_memory::held_bytes();
            let mut fixed = EvalScratchGuard::default();
            let value = if allocations.is_some() {
                node.eval_admitted(frame, active, &mut args, &mut fixed)?
            } else {
                node.eval(frame, active, &mut args)?
            };
            let mut slot = Slot {
                remaining: node.uses,
                value: Some(value),
                charge: SlotCharge::default(),
            };
            if let Some(allocations) = &mut allocations {
                // Register aliases before retiring inputs, even if a later node
                // still has a use of the original slot.
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(before);
                // NULLIF can retain a new validity bitmap on a borrowed string.
                let metered = !node.output_type.is_variable_width()
                    || node.is_nullif()
                    || matches!(node.op.as_ref(), Op::Cast(_));
                slot.charge = allocations.retain(
                    slot.value.as_ref().unwrap(),
                    delta,
                    metered.then_some(fixed),
                )?;
                let mut freed = 0;
                for (&id, arg) in node.inputs.iter().zip(args.drain(..)) {
                    if slots[id].remaining == 0 {
                        let mut charge = std::mem::take(&mut slots[id].charge);
                        if slot
                            .value
                            .as_ref()
                            .is_some_and(|out| out.shares_storage(&arg))
                        {
                            slot.charge.orphan += std::mem::take(&mut charge.orphan);
                        }
                        freed += allocations.release(charge);
                    }
                }
                if node.uses == 0 {
                    slot.value = None;
                    freed += allocations.release(std::mem::take(&mut slot.charge));
                }
                goose_vector::eval_memory::release_eval_bytes(freed);
            } else {
                args.clear();
            }
            slots.push(slot);
        }
        let outputs = self.outputs.iter().map(|&id| slots[id].consume()).collect();
        rollback.disarm();
        Ok(outputs)
    }

    pub(crate) fn on_rows(&self, frame: Frame<'_>, rows: &[u32]) -> exn::Result<Value, ExecError> {
        if rows.len() == frame.batch.num_rows {
            return self.value(frame, None);
        }
        let indices: Vec<_> = self.used_slots.iter().map(|&i| frame.index(i)).collect();
        let batch = frame
            .batch
            .gather_selected(&indices, rows)
            .map_err(ExecError::from_vector)?;
        self.value(
            Frame {
                batch: &batch,
                udfs: frame.udfs,
                slots: Some(&self.used_slots),
                preserve_dictionaries: frame.preserve_dictionaries,
            },
            None,
        )
    }

    fn try_eval(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
        ty: &DataType,
    ) -> exn::Result<Value, ExecError> {
        let n = frame.batch.num_rows;
        if n == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
            return Ok(Vector::new_null(ty.clone(), n));
        }
        match self.value(frame, active) {
            Err(err) if err.code.is_try_recoverable() => {}
            other => return other,
        }
        let active_len = active.map_or(n, SelectivityVector::active_count);
        let mut out_guard = EvalScratchGuard::default();
        let workspace = active_len
            .saturating_mul(std::mem::size_of::<u32>())
            .saturating_add(n.saturating_mul(std::mem::size_of::<u32>()));
        out_guard
            .try_reserve_total(workspace)
            .map_err(ExecError::from_vector)?;
        let rows = active.unwrap_or(&SelectivityVector::all(n)).to_indices();
        let mut recovery = TryRecovery::new(n);
        self.recover(
            frame,
            ty,
            &rows,
            &mut recovery,
            QueryDeadline::current(),
            rows.len() == n,
        )?;
        recovery.finish(ty)
    }

    fn recover(
        &self,
        frame: Frame<'_>,
        ty: &DataType,
        rows: &[u32],
        recovery: &mut TryRecovery,
        deadline: QueryDeadline,
        known_failed: bool,
    ) -> exn::Result<(), ExecError> {
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline exceeded"));
        }
        if !known_failed {
            let mark = goose_vector::eval_memory::held_bytes();
            match self.on_rows(frame, rows) {
                Ok(values) => {
                    let values = if values.data_type() == *ty {
                        values
                    } else {
                        goose_function::cast_vector(&values, ty).map_err(ExecError::from_vector)?
                    };
                    recovery.push(rows, values);
                    return Ok(());
                }
                Err(err) if err.code.is_try_recoverable() => {
                    let now = goose_vector::eval_memory::held_bytes();
                    goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(mark));
                }
                Err(err) => return Err(err),
            }
        }
        if rows.len() > 1 {
            let (left, right) = rows.split_at(rows.len() / 2);
            self.recover(frame, ty, left, recovery, deadline, false)?;
            self.recover(frame, ty, right, recovery, deadline, false)?;
        }
        Ok(())
    }
}

impl DagNode {
    fn is_nullif(&self) -> bool {
        matches!(self.op.as_ref(), Op::ScalarFn(entry) if entry.func == ScalarFunc::NullIf)
    }

    fn eval_admitted(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
        args: &mut Vec<Value>,
        fixed: &mut EvalScratchGuard,
    ) -> exn::Result<Value, ExecError> {
        // Dictionary-vs-constant native arithmetic can evaluate on entries and reuse
        // the existing codes, applying any partial active mask only to dictionary validity.
        if let Op::Binary(entry) = self.op.as_ref()
            && entry.op.is_arithmetic()
            && let (Vector::Dictionary(dict), Vector::Constant(_))
            | (Vector::Constant(_), Vector::Dictionary(dict)) = (&args[0], &args[1])
            && dict.values.len() < dict.indices.len()
            && goose_ir::decimal::arithmetic_type(
                &args[0].data_type(),
                entry.op,
                &args[1].data_type(),
            )
            .as_ref()
                == Some(&self.output_type)
        {
            let entries = dict.values.len();
            let bytes = entries
                .saturating_mul(self.output_type.nominal_byte_width())
                .saturating_add(bitmap_bytes(entries));
            // Broadcasts stay scalar. A widening cast of the varying operand
            // can coexist with the result. Fixed-point and integer division
            // read native coefficients without a cast buffer.
            let cast_entries = dict.values.data_type() != self.output_type
                && !matches!(self.output_type, DataType::Decimal(..))
                && !(entry.op == BinaryOp::Div && args.iter().all(|v| v.data_type().is_integer()));
            let partial_mask_bytes =
                if dict.nulls.is_some() && active.is_some_and(|m| !m.is_all_selected()) {
                    bitmap_bytes(frame.batch.num_rows)
                } else {
                    0
                };
            let workspace = if cast_entries {
                bytes.saturating_mul(2)
            } else {
                bytes
            }
            .saturating_add(partial_mask_bytes);
            fixed
                .try_resize(workspace)
                .map_err(ExecError::from_vector)?;
            if let Some(value) =
                goose_function::kernels::eval_dictionary_broadcast(&args[0], entry.op, &args[1])
            {
                let masked = if let Some(mask) = active
                    .filter(|m| !m.is_all_selected())
                    .and_then(SelectivityVector::bitmap)
                {
                    value
                        .with_active_rows(Some(mask))
                        .map_err(ExecError::from_vector)?
                } else {
                    value
                };
                return Ok(masked);
            }
            // An unused or inactive entry may fail. Admit dense evaluation before
            // retrying on referenced rows, preserving their error order.
        }
        fixed
            .try_resize(self.fixed_workspace(frame, active, args))
            .map_err(ExecError::from_vector)?;
        self.eval(frame, active, args)
    }

    // Dense primitive kernels allocate their data and validity directly.
    // Nested blocks, gathers and variable-width builders admit their own
    // storage. A borrowed column needs no workspace.
    fn fixed_workspace(&self, frame: Frame<'_>, active: Mask<'_>, args: &[Value]) -> usize {
        let ty = &self.output_type;
        let n = frame.batch.num_rows;
        let bits = bitmap_bytes(n);
        let partial_active = active.is_some_and(|m| !m.is_all_selected());
        if let Op::Cast(_) = self.op.as_ref() {
            return if active.is_some_and(SelectivityVector::is_empty_selection) {
                0
            } else {
                args[0].cast_workspace(ty, partial_active)
            };
        }
        if ty.is_variable_width() && !self.is_nullif() {
            return 0;
        }
        let all_constants = || args.iter().all(|v| matches!(v, Vector::Constant(_)));
        match self.op.as_ref() {
            Op::Literal(_) | Op::Column(_) | Op::Case { .. } | Op::Try(_) => return 0,
            Op::NullIfValidity(_) if all_constants() => {
                return bits * usize::from(partial_active);
            }
            Op::NullIfValidity(_) => return 3 * bits,
            Op::Binary(entry) if entry.op.is_distinct_comparison() && all_constants() => {
                return if partial_active { 2 * bits } else { 0 };
            }
            Op::IsNull(negated) => {
                if partial_active {
                    return bits;
                }
                if !args[0].may_have_nulls() {
                    return 0;
                }
                let borrowed = matches!(&args[0], Vector::Flat(_));
                return bits * (usize::from(!borrowed) + usize::from(!*negated));
            }
            // Lower and upper comparisons plus their conjunction, each
            // with values and validity. A guard needs two selection masks.
            Op::Between { .. } => return 6 * bits,
            Op::Guard(..) => return 4 * bits,
            Op::AdjustedDecimalProduct(_) => {
                return n.saturating_mul(size_of::<i128>()).saturating_add(bits);
            }
            Op::LiteralIn(set) => return set.projection_workspace(&args[0], active),
            Op::Coalesce(..) if !args[0].may_have_nulls() => {
                return args[0].cast_workspace(ty, partial_active);
            }
            Op::InList(_) | Op::ShortPrefixIn(..) => return 2 * bits,
            _ => {}
        }
        if self.is_nullif() && matches!(&args[0], Vector::Constant(c) if c.value().is_null()) {
            return 0;
        }
        if all_constants() {
            return if !partial_active {
                0
            } else if *ty == DataType::Boolean {
                bits
            } else {
                n.saturating_mul(size_of::<u32>())
            };
        }
        if self.is_nullif() {
            // Equality overlaps the keep mask. Nullable comparisons can
            // also materialize validity before intersecting the two.
            return bits * (2 + usize::from(args.iter().any(|v| v.may_have_nulls())));
        }
        let borrows_decimal_dictionary = |v: &Vector| -> bool {
            match v {
                Vector::Dictionary(d)
                    if d.indices
                        .as_slice()
                        .iter()
                        .all(|&idx| (idx as usize) < d.values.len()) =>
                {
                    match d.values.as_ref() {
                        FlatVector::Decimal128 { .. } => true,
                        FlatVector::Int64 { .. } => !partial_active,
                        _ => false,
                    }
                }
                _ => false,
            }
        };
        let data = if *ty == DataType::Boolean {
            bits
        } else {
            n.saturating_mul(ty.nominal_byte_width())
        };
        let (out_nulls, decoded_operands) = match self.op.as_ref() {
            Op::Binary(entry) if entry.op.is_arithmetic() || entry.op.is_bitwise() => {
                let decimal = matches!(ty, DataType::Decimal(..));
                // True division reads native integer coefficients. Integer DIV
                // and the ordinary primitive kernels first cast to a common type.
                let integer_division =
                    entry.op == BinaryOp::Div && args.iter().all(|v| v.data_type().is_integer());
                let native_division = matches!(entry.op, BinaryOp::IntDiv | BinaryOp::Div)
                    && args
                        .iter()
                        .all(|v| goose_ir::decimal::parts(&v.data_type()).is_some());
                let masked_cast = partial_active && !native_division;
                // Sparse decimal evaluation converts integer inputs before
                // running the fixed-point loop. Dense native kernels read
                // coefficients directly, including integer division.
                let decimal_cast = decimal
                    && !native_division
                    && (goose_ir::decimal::arithmetic_type(
                        &args[0].data_type(),
                        entry.op,
                        &args[1].data_type(),
                    )
                    .as_ref()
                        != Some(ty)
                        || partial_active
                            && (args.iter().any(|v| matches!(v, Vector::Dictionary(_)))
                                || active.is_some_and(|m| m.active_count() < n.div_ceil(2))));
                let fused_div = entry.op == BinaryOp::Div
                    && (!partial_active || native_division)
                    && matches!(&args[1], Vector::Constant(_))
                    && matches!(&args[0], Vector::Flat(FlatVector::Decimal128 { values, .. })
                        if goose_function::kernels::decimal_magnitude_bound(values.as_slice()) <= i64::MAX as u128);
                let decoded = args
                    .iter()
                    .map(|v| {
                        if decimal_cast && v.data_type().is_integer() {
                            return if matches!(v, Vector::Constant(_)) {
                                v.cast_workspace(ty, partial_active)
                            } else {
                                data.saturating_add(bits)
                            };
                        }
                        if fused_div || (decimal && borrows_decimal_dictionary(v)) {
                            return 0;
                        }
                        if decimal || integer_division || v.data_type() == *ty {
                            return v.dictionary_decode_bytes(bits);
                        }
                        if matches!(v, Vector::Constant(_)) && !masked_cast {
                            return 0;
                        }
                        let cast = v.cast_workspace(ty, masked_cast);
                        // A cast that preserves codes must still be decoded at the
                        // promoted width for the primitive slice loop.
                        if matches!(v, Vector::Dictionary(d) if d.values.len() < n)
                            || matches!(v, Vector::Constant(_))
                        {
                            cast.saturating_add(data).saturating_add(bits)
                        } else {
                            cast
                        }
                    })
                    .fold(0usize, usize::saturating_add);
                (bits, decoded)
            }
            Op::Binary(entry) if matches!(entry.op, BinaryOp::And | BinaryOp::Or) => {
                let out_nulls = if partial_active || args.iter().any(|v| v.may_have_nulls()) {
                    bits
                } else {
                    0
                };
                let decoded = args
                    .iter()
                    .map(|v| logical_decode_bytes(v, bits))
                    .fold(0usize, usize::saturating_add);
                (out_nulls, decoded)
            }
            Op::Unary(_) => {
                let out_nulls =
                    if *ty == DataType::Boolean && !partial_active && !args[0].may_have_nulls() {
                        0
                    } else {
                        bits
                    };
                let decoded = args[0].dictionary_decode_bytes(bits);
                (out_nulls, decoded)
            }
            _ => (bits, 0),
        };
        data.saturating_add(out_nulls)
            .saturating_add(decoded_operands)
    }

    pub fn eval(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
        args: &mut Vec<Value>,
    ) -> exn::Result<Value, ExecError> {
        let n = frame.batch.num_rows;
        let ty = &self.output_type;
        let bitmap = active.and_then(SelectivityVector::bitmap);
        let result = match self.op.as_ref() {
            Op::Column(i) => return widen_column(frame.column(*i), ty),
            Op::Literal(v) => literal_vector(v, n)?,
            Op::Cast(try_cast) => {
                let cast = if *try_cast {
                    goose_function::eval_try_cast
                } else {
                    goose_function::eval_cast
                };
                cast(&args[0], active, ty).map_err(ExecError::from_function)?
            }
            Op::Unary(entry) => {
                (entry.eval)(entry.op, &args[0], active, ty).map_err(ExecError::from_function)?
            }
            Op::Binary(entry) => binary(entry, &args[0], &args[1], active, ty)?,
            Op::IsNull(negated) => {
                goose_function::kernels::eval_is_null_with_active(&args[0], *negated, active)
            }
            Op::NullIfValidity(negated) => {
                let valid = if let (Vector::Constant(left), Vector::Constant(right)) =
                    (&args[0], &args[1])
                {
                    // Inactive rows are NULL. A non-null constant result
                    // therefore has exactly the active mask as its validity.
                    let is_null = left.value().is_null()
                        || left
                            .value()
                            .sql_partial_cmp(right.value())
                            .is_some_and(|o| o.is_eq());
                    let Some(mask) = bitmap.filter(|_| !is_null) else {
                        return Ok(Vector::new_constant(
                            ScalarValue::Boolean(is_null != *negated),
                            n,
                        ));
                    };
                    mask.clone()
                } else {
                    let mut keep =
                        goose_function::registry::nullif_keep(&args[0], &args[1], active)
                            .map_err(ExecError::from_function)?;
                    if let Some(valid) = args[0].null_bitmap() {
                        keep = keep.intersect(&SelectivityVector::from_bitmap(valid));
                    }
                    keep.into_bitmap()
                };
                Vector::Flat(FlatVector::Boolean {
                    values: if *negated { valid } else { valid.bitwise_not() },
                    nulls: None,
                })
            }
            Op::Between { negated } => {
                let lower = binary(
                    lookup_binary(BinaryOp::GtEq),
                    &args[0],
                    &args[1],
                    active,
                    ty,
                )?;
                let upper = binary(
                    lookup_binary(BinaryOp::LtEq),
                    &args[0],
                    &args[2],
                    active,
                    ty,
                )?;
                let out = binary(lookup_binary(BinaryOp::And), &lower, &upper, active, ty)?;
                if *negated {
                    let entry = FuncRegistry::get()
                        .unary(UnaryOp::Not)
                        .expect("registered NOT");
                    (entry.eval)(entry.op, &out, active, ty).map_err(ExecError::from_function)?
                } else {
                    out
                }
            }
            Op::ExternalScalar(slot, handling, nullable) => {
                let slots = frame
                    .udfs
                    .ok_or_else(|| ExecError::internal("Missing external scalar state"))?;
                let mut states = slots
                    .states
                    .try_borrow_mut()
                    .map_err(|_| ExecError::internal("Recursive scalar invocation"))?;
                let state = states
                    .get_mut(*slot)
                    .ok_or_else(|| ExecError::internal("Invalid external scalar slot"))?;
                return invoke_external(
                    state.as_mut(),
                    args,
                    active,
                    n,
                    ty,
                    (*handling, *nullable),
                    slots.context,
                );
            }
            Op::ScalarFn(entry) => scalar(entry, args, active, ty, n, frame.preserve_dictionaries)?,
            Op::VariantFieldPath(fields, text) => {
                goose_function::variant::eval_variant_field_path(&args[0], fields, *text, active)
                    .map_err(ExecError::from_function)?
            }
            Op::AdjustedDecimalProduct(a) => {
                let factor = &args[0];
                let input = &args[1];
                if let Some(v) = goose_function::kernels::try_adjusted_decimal_product_selected(
                    factor,
                    input,
                    &a.literal,
                    (a.inner.op, a.left_constant),
                    &a.inner_type,
                    ty,
                    bitmap,
                ) {
                    return Ok(v);
                }
                let literal = Vector::new_constant(a.literal.clone(), n);
                let (l, r) = if a.left_constant {
                    (&literal, input)
                } else {
                    (input, &literal)
                };
                // The unfused adjustment stays live until multiplication finishes.
                let mut intermediate = EvalScratchGuard::default();
                let bytes = if matches!(input, Vector::Constant(_)) {
                    input.cast_workspace(&a.inner_type, bitmap.is_some())
                } else {
                    n.saturating_mul(a.inner_type.nominal_byte_width())
                        .saturating_add(bitmap_bytes(n))
                };
                intermediate
                    .try_reserve_total(bytes)
                    .map_err(ExecError::from_vector)?;
                let adjusted = binary(a.inner, l, r, active, &a.inner_type)?;
                let (l, r) = if a.factor_first {
                    (factor, &adjusted)
                } else {
                    (&adjusted, factor)
                };
                binary(a.mul, l, r, active, ty)?
            }
            Op::InList(negated) => dynamic_in(args, *negated, active, n),
            Op::LiteralIn(set) => set.eval_vector(&args[0], active),
            Op::ShortPrefixIn(prefix, fallback) => {
                let result = if frame.slots.is_none() {
                    prefix.eval_vector(frame.batch)
                } else {
                    prefix.eval_input(frame.column(prefix.slot))
                };
                let Some(out) = result else {
                    return fallback.value(frame, active);
                };
                out
            }
            Op::CompiledLike(matcher) => matcher
                .eval(&args[0], active)
                .map_err(ExecError::from_function)?,
            Op::CompiledRegex(matcher) => matcher
                .eval(&args[0], active)
                .map_err(ExecError::from_function)?,
            Op::Guard(entry, right) => {
                let settled = select_boolean(&args[0], entry.op == BinaryOp::Or, active)
                    .map_err(ExecError::from_vector)?;
                let remaining = active
                    .unwrap_or(&SelectivityVector::all(n))
                    .difference(&settled);
                drop(settled);
                if remaining.is_empty_selection() {
                    return Vector::new_constant(ScalarValue::Boolean(entry.op == BinaryOp::Or), n)
                        .with_active_rows(bitmap)
                        .map_err(ExecError::from_vector);
                }
                // The logical kernel builds fresh result words, so no RHS
                // storage survives the combination.
                let _rhs_memory = EvalRollback::enter();
                let rhs = right.value(frame, Some(&remaining))?;
                let mut decoded = EvalScratchGuard::default();
                if !matches!((&args[0], &rhs), (Vector::Constant(_), Vector::Constant(_))) {
                    let bits = bitmap_bytes(n);
                    decoded
                        .try_reserve_total(
                            logical_decode_bytes(&args[0], bits)
                                .saturating_add(logical_decode_bytes(&rhs, bits)),
                        )
                        .map_err(ExecError::from_vector)?;
                }
                binary(entry, &args[0], &rhs, active, ty)?
            }
            Op::Coalesce(rest) => {
                let mut remaining = active.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                for arg in rest {
                    let Some(valid) = args.last().unwrap().null_bitmap() else {
                        break;
                    };
                    remaining = remaining.difference(&SelectivityVector::from_bitmap(valid));
                    if remaining.is_empty_selection() {
                        break;
                    }
                    args.push(arg.value(frame, Some(&remaining))?);
                }
                let entry = FuncRegistry::get()
                    .scalar(ScalarFunc::Coalesce)
                    .expect("registered COALESCE");
                scalar(entry, args, active, ty, n, frame.preserve_dictionaries)?
            }
            Op::Try(block) => return block.try_eval(frame, active, ty),
            Op::Case {
                operand,
                branches,
                otherwise,
                simple,
            } => {
                if let Some(filter) = simple
                    && let Ok(selected) = filter.eval_frame(frame, active)
                {
                    return case::simple_case(
                        frame,
                        ty,
                        &branches[0].1,
                        otherwise.as_ref(),
                        active,
                        selected,
                    );
                }
                return case::case(
                    frame,
                    ty,
                    operand.as_ref(),
                    branches,
                    otherwise.as_ref(),
                    active,
                );
            }
        };
        Ok(result)
    }
}

fn invoke_external(
    state: &mut dyn goose_function::UdfState,
    args: &[Vector],
    active: Mask<'_>,
    n: usize,
    ty: &DataType,
    (handling, nullable): (goose_ir::NullHandling, bool),
    context: &goose_function::EvalContext<'_>,
) -> exn::Result<Vector, ExecError> {
    let mut mask_charge = EvalScratchGuard::default();
    let strict;
    let active =
        if handling == goose_ir::NullHandling::Strict && args.iter().any(Vector::may_have_nulls) {
            mask_charge
                .try_reserve_total(bitmap_bytes(n))
                .map_err(ExecError::from_vector)?;
            let mut valid = goose_vector::MutableBitmap::new_all_unset(n);
            for row in active.unwrap_or(&SelectivityVector::all(n)).iter_selected() {
                if args.iter().all(|v| !v.is_null(row)) {
                    valid.set(row);
                }
            }
            strict = SelectivityVector::from_bitmap(valid.freeze());
            Some(&strict)
        } else {
            active
        };
    if n == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(ty.clone(), n));
    }
    // Compact even stateless calls under a mask so a kernel cannot inspect or
    // raise a value error on dead lanes. Scatter NULLs into the original shape.
    let mask = active.filter(|m| !m.is_all_selected());
    let rows = mask.map_or(n, SelectivityVector::active_count);
    let mut scratch = EvalScratchGuard::default();
    let decode = args
        .iter()
        .filter(|v| mask.is_some() || !matches!(v, Vector::Flat(_)))
        .map(|v| v.decoded_bytes_for(0..v.len(), mask, rows))
        .fold(0usize, usize::saturating_add);
    let indices = if mask.is_some() {
        n.saturating_add(rows).saturating_mul(size_of::<u32>())
    } else {
        0
    };
    scratch
        .try_reserve_total(decode.saturating_add(indices))
        .map_err(ExecError::from_vector)?;
    let selected = mask.map(SelectivityVector::to_indices);
    let mut flat = Vec::with_capacity(args.len());
    for arg in args {
        let gathered;
        let arg = if let Some(indices) = &selected {
            gathered = arg
                .gather_with_indices(indices)
                .map_err(ExecError::from_vector)?;
            &gathered
        } else {
            arg
        };
        flat.push(Vector::Flat(
            arg.try_to_flat().map_err(ExecError::from_vector)?,
        ));
    }
    let batch = goose_function::ScalarBatch::new(&flat, rows);
    let out = state
        .invoke(&batch, context)
        .map_err(super::external::exec_error)?;
    if out.len() != rows
        || out.data_type() != *ty
        || (!nullable && out.may_have_nulls() && (0..rows).any(|i| out.is_null(i)))
        || matches!(*ty, DataType::Decimal(p, _) if !super::prepare::decimal_column_within_precision(&out, p))
    {
        return Err(super::external::exec_error(
            goose_function::UdfError::Fatal(goose_function::UdfFatalError::ContractViolation(
                format!(
                    "External scalar expected {rows} rows of {ty} (nullable={nullable}), got {} of {} with invalid shape, type, precision or nullability",
                    out.len(),
                    out.data_type()
                ),
            )),
        ));
    }
    if let Some(indices) = selected {
        let mut result = TryRecovery::new(n);
        result.push(&indices, out);
        result.finish(ty)
    } else {
        Ok(out)
    }
}

fn dynamic_in(args: &[Value], negated: bool, active: Mask<'_>, n: usize) -> Vector {
    if args.len() == 1 {
        return Vector::new_constant(ScalarValue::Boolean(negated), n)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .expect("validated mask");
    }
    crate::expr_compile::matchers::boolean(n, |r| {
        if active.is_some_and(|a| !a.is_selected(r)) || args[0].is_null(r) {
            return None;
        }
        let value = args[0].get_scalar(r);
        let mut result = Some(negated);
        for arg in &args[1..] {
            let item = arg.get_scalar(r);
            if item.is_null() {
                result = None;
            } else if value.sql_partial_cmp(&item).is_some_and(|o| o.is_eq()) {
                return Some(!negated);
            }
        }
        result
    })
}
