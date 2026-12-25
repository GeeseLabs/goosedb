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

//! Generated integer and timestamp rows with independently addressable split boundaries.

use std::any::Any;
use std::sync::Arc;

use exn::Result;
use goose_function::temporal::MICROS_PER_DAY;
use goose_function::temporal::date_add;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::types::TemporalUnit;
use goose_vector::CustomMorsel;
use goose_vector::FlatVector;
use goose_vector::IoMorsel;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::IoError;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::encode_io_stage_scan;

pub(crate) mod test_internal {
    use serde::Deserialize;
    use serde::Serialize;

    #[derive(Clone, Debug, Serialize, Deserialize)]
    pub struct RangeStageScan {
        pub(super) start: i64,
        pub(super) stop: i64,
        pub(super) step: i64,
        pub(super) unit: Option<String>,
        pub(super) inclusive: bool,
    }
}
pub(crate) use test_internal::RangeStageScan;

#[derive(Clone, Copy)]
enum Step {
    Fixed(i128),
    Calendar(TemporalUnit, i64),
}

/// A table that creates rows as its local or distributed morsels are consumed.
pub struct RangeTableSource {
    name: String,
    schema: Schema,
    spec: RangeStageScan,
    step: Step,
    total_rows: u64,
}

#[derive(Debug)]
struct RangeMorsel {
    offset: u64,
    len: usize,
    project_value: bool,
}

impl CustomMorsel for RangeMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.len
    }

    fn locality_sub_id(&self) -> u64 {
        self.offset
    }
}

impl RangeTableSource {
    /// Opens a generated table from the typed arguments encoded by the SQL binder.
    pub fn from_scan_query(name: &str, kind: &str, query: &str) -> Result<Self, IoError> {
        let arg = |key| {
            query
                .split('&')
                .filter_map(|x| x.split_once('='))
                .find_map(|(k, v)| (k == key).then_some(v))
        };
        let value = |key| {
            arg(key)
                .and_then(|v| v.parse::<i64>().ok())
                .ok_or_else(|| IoError::invalid_sql(format!("Invalid {kind} {key}")))
        };
        let spec = RangeStageScan {
            start: value("start")?,
            stop: value("stop")?,
            step: value("step")?,
            unit: arg("unit").map(str::to_owned),
            inclusive: kind == "generate_series",
        };
        Self::from_stage(name, spec)
    }

    pub(crate) fn from_stage(name: &str, spec: RangeStageScan) -> Result<Self, IoError> {
        if spec.step == 0 {
            exn::bail!(IoError::invalid_sql("Range step must be nonzero"));
        }
        let step = match spec.unit.as_deref() {
            None => Step::Fixed(i128::from(spec.step)),
            Some(unit) => {
                let unit = TemporalUnit::parse(unit)
                    .ok_or_else(|| IoError::invalid_sql("Invalid range interval unit"))?;
                if matches!(
                    unit,
                    TemporalUnit::Year | TemporalUnit::Quarter | TemporalUnit::Month
                ) {
                    Step::Calendar(unit, spec.step)
                } else {
                    let micros = date_add(unit, spec.step, 0)
                        .map_err(|e| IoError::overflow(e.to_string()))?;
                    Step::Fixed(micros)
                }
            }
        };
        let column = if spec.inclusive {
            "generate_series"
        } else {
            "range"
        };
        let data_type = if spec.unit.is_some() {
            DataType::TimestampMicros
        } else {
            DataType::Int64
        };
        let schema = Schema::new(vec![Field::new(column, data_type, false)]);
        let total_rows = count(&spec, step)?;
        Ok(Self {
            name: name.to_owned(),
            schema,
            spec,
            step,
            total_rows,
        })
    }

    fn value(&self, index: u64) -> Result<ScalarValue, IoError> {
        let raw = match self.step {
            Step::Fixed(width) => i128::from(self.spec.start) + i128::from(index) * width,
            Step::Calendar(unit, width) => calendar_at(self.spec.start, unit, width, index)
                .ok_or_else(|| IoError::overflow("Range timestamp overflow"))?,
        };
        let value = i64::try_from(raw).map_err(|_| IoError::overflow("Range value overflow"))?;
        Ok(if self.spec.unit.is_some() {
            ScalarValue::TimestampMicros(value)
        } else {
            ScalarValue::Int64(value)
        })
    }
}

fn calendar_at(start: i64, unit: TemporalUnit, step: i64, index: u64) -> Option<i128> {
    let span = i64::try_from(i128::from(step) * i128::from(index)).ok()?;
    date_add(unit, span, i128::from(start)).ok()
}

/// Fills `len` rows for a fixed-width range directly into a typed `i64` buffer.
///
/// The range row count is validated up front in [`count`], so every emitted value
/// lies between `start` and `stop` and therefore fits in `i64`. The affine
/// recurrence below is a single `start + step * i` chain that the compiler can
/// vectorize without per-row overflow checks or intermediate `ScalarValue`s.
fn build_fixed_column(
    is_timestamp: bool,
    spec_start: i64,
    width: i128,
    start: u64,
    len: usize,
) -> Result<Vector, IoError> {
    let mut buf = MutableBuffer::<i64>::with_capacity(len);
    if len > 0 {
        let base = i128::from(spec_start) + i128::from(start) * width;
        if let Ok(step) = i64::try_from(width) {
            let first =
                i64::try_from(base).map_err(|_| IoError::overflow("Range value overflow"))?;
            // `wrapping_add` keeps the recurrence panic-free on the final, unused
            // increment past the last written row (e.g. the row after `i64::MAX`).
            // Every value that is actually written lies inside the validated range,
            // so the wrapping arithmetic reproduces it exactly.
            let mut value = first;
            for slot in &mut buf.spare_capacity_mut()[..len] {
                slot.write(value);
                value = value.wrapping_add(step);
            }
            // SAFETY: every slot in `0..len` was written exactly once above.
            unsafe { buf.set_len(len) };
        } else {
            // Temporal interval widths can exceed `i64` for 1- or 2-row ranges.
            for i in 0..len {
                let raw = base + i128::from(i as u64) * width;
                let value =
                    i64::try_from(raw).map_err(|_| IoError::overflow("Range value overflow"))?;
                buf.push(value);
            }
        }
    }
    let values = buf.freeze();
    Ok(if is_timestamp {
        Vector::Flat(FlatVector::TimestampMicros {
            values,
            nulls: None,
        })
    } else {
        Vector::Flat(FlatVector::Int64 {
            values,
            nulls: None,
        })
    })
}

fn build_calendar_column(
    is_timestamp: bool,
    spec_start: i64,
    unit: TemporalUnit,
    width: i64,
    start: u64,
    len: usize,
) -> Result<Vector, IoError> {
    let values = (start..start + len as u64)
        .map(|row| {
            let raw = calendar_at(spec_start, unit, width, row)
                .ok_or_else(|| IoError::overflow("Range timestamp overflow"))?;
            let value =
                i64::try_from(raw).map_err(|_| IoError::overflow("Range value overflow"))?;
            Ok(if is_timestamp {
                ScalarValue::TimestampMicros(value)
            } else {
                ScalarValue::Int64(value)
            })
        })
        .collect::<Result<Vec<_>, IoError>>()?;
    let data_type = if is_timestamp {
        DataType::TimestampMicros
    } else {
        DataType::Int64
    };
    Vector::from_scalars(&data_type, &values).map_err(IoError::from_vector)
}

fn build_column(
    is_timestamp: bool,
    spec_start: i64,
    step: Step,
    start: u64,
    len: usize,
) -> Result<Vector, IoError> {
    match step {
        Step::Fixed(width) => build_fixed_column(is_timestamp, spec_start, width, start, len),
        Step::Calendar(unit, width) => {
            build_calendar_column(is_timestamp, spec_start, unit, width, start, len)
        }
    }
}

fn count(spec: &RangeStageScan, step: Step) -> Result<u64, IoError> {
    let forward = spec.step > 0;
    let in_range = |value: i128| {
        let order = value.cmp(&i128::from(spec.stop));
        if order.is_eq() {
            spec.inclusive
        } else {
            order.is_lt() == forward
        }
    };
    if !in_range(i128::from(spec.start)) {
        return Ok(0);
    }
    let distance = (i128::from(spec.stop) - i128::from(spec.start)).abs();
    match step {
        Step::Fixed(width) => {
            let width = width.abs();
            let rows = if spec.inclusive {
                distance / width + 1
            } else {
                (distance + width - 1) / width
            };
            u64::try_from(rows).map_err(|_| IoError::overflow("Range row count exceeds u64").into())
        }
        Step::Calendar(unit, width) => {
            // Every calendar step spans at least 28 days. Find the first excluded timestamp.
            let mut lo = 1;
            let mut hi = (distance / (28 * i128::from(MICROS_PER_DAY))) as u64 + 2;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if calendar_at(spec.start, unit, width, mid).is_some_and(in_range) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            Ok(lo)
        }
    }
}

impl TableSource for RangeTableSource {
    fn integer_bounds(&self, name: &str) -> Option<(i128, i128)> {
        if self.spec.unit.is_some() || self.schema.field(0).name != name {
            return None;
        }
        let start = i128::from(self.spec.start);
        let last = self
            .value(self.total_rows.checked_sub(1)?)
            .ok()?
            .as_integer()?;
        Some((start.min(last), start.max(last)))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.total_rows.saturating_mul(8))
    }
    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: self.total_rows,
            source: goose_ir::stats::Provenance::GeneratedRows,
        })
    }
    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn encode_stage_source(&self, _filters: &[Expr]) -> Result<Option<Vec<u8>>, IoError> {
        Ok(Some(encode_io_stage_scan(
            &IoStageScanPayload::Range(self.spec.clone()),
            &[],
            crate::HttpUrlPolicy::BlockMetadataAndLinkLocal,
        )?))
    }

    fn plan_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let project_value = match req.projection {
            None | Some([0]) => true,
            Some([]) => false,
            _ => exn::bail!(IoError::invalid_sql("Invalid range projection")),
        };
        // Keep plans bounded even when a LIMIT reads a small prefix of a very large range.
        let width = (req.morsel_size.max(1) as u64).max(self.total_rows.div_ceil(4096));
        let mut offset = 0;
        let mut morsels = Vec::new();
        while offset < self.total_rows {
            let len = width.min(self.total_rows - offset);
            let count = usize::try_from(len)
                .map_err(|_| IoError::overflow("Range split exceeds addressable size"))?;
            morsels.push(IoMorsel::custom(RangeMorsel {
                offset,
                len: count,
                project_value,
            }));
            offset += len;
        }
        Ok((morsels, ScanPlanStats::default()))
    }

    fn read_morsel(&self, morsel: &IoMorsel, batch_size: usize) -> Result<Vec<RowVector>, IoError> {
        let mut batches = Vec::new();
        self.read_morsel_streaming(morsel, batch_size, usize::MAX, &mut |batch| {
            batches.push(batch);
            Ok(true)
        })?;
        Ok(batches)
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        let morsel = morsel
            .downcast_custom::<RangeMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a range morsel"))?;
        let size = batch_size
            .max(1)
            .min((max_window_bytes / std::mem::size_of::<ScalarValue>()).max(1));
        let schema = Arc::new(if morsel.project_value {
            self.schema.clone()
        } else {
            Schema::empty()
        });
        Ok(Some(Box::new(RangeMorselCursor {
            spec_start: self.spec.start,
            is_timestamp: self.spec.unit.is_some(),
            step: self.step,
            schema,
            base_offset: morsel.offset,
            total_len: morsel.len,
            project_value: morsel.project_value,
            batch_size: size,
            emitted: 0,
        })))
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        let morsel = morsel
            .downcast_custom::<RangeMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a range morsel"))?;
        let size = batch_size
            .max(1)
            .min((max_window_bytes / std::mem::size_of::<ScalarValue>()).max(1));
        let schema = Arc::new(if morsel.project_value {
            self.schema.clone()
        } else {
            Schema::empty()
        });
        for offset in (0..morsel.len).step_by(size) {
            let len = size.min(morsel.len - offset);
            let columns = if morsel.project_value {
                let start = morsel.offset + offset as u64;
                vec![build_column(
                    self.spec.unit.is_some(),
                    self.spec.start,
                    self.step,
                    start,
                    len,
                )?]
            } else {
                Vec::new()
            };
            let batch = RowVector::new_with_rows(schema.clone(), columns, len)
                .map_err(IoError::from_vector)?;
            if !on_batch(batch)? {
                break;
            }
        }
        Ok(())
    }
}

struct RangeMorselCursor {
    spec_start: i64,
    is_timestamp: bool,
    step: Step,
    schema: Arc<Schema>,
    base_offset: u64,
    total_len: usize,
    project_value: bool,
    batch_size: usize,
    emitted: usize,
}

impl goose_vector::MorselBatchCursor for RangeMorselCursor {
    fn poll_next_batch(&mut self) -> Result<goose_vector::MorselPoll, IoError> {
        if self.emitted >= self.total_len {
            return Ok(goose_vector::MorselPoll::Done);
        }
        let len = self.batch_size.min(self.total_len - self.emitted);
        let columns = if self.project_value {
            let start = self.base_offset + self.emitted as u64;
            vec![build_column(
                self.is_timestamp,
                self.spec_start,
                self.step,
                start,
                len,
            )?]
        } else {
            Vec::new()
        };
        self.emitted += len;
        let batch = RowVector::new_with_rows(Arc::clone(&self.schema), columns, len)
            .map_err(IoError::from_vector)?;
        Ok(goose_vector::MorselPoll::Batch(batch))
    }
}
