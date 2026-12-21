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

//! Aggregate complete, disjoint integer key domains independently. Equal endpoints
//! (including across files or fragments) always belong to the same component.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_vector::FlatVector;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;
use goose_vector::Vector;

use super::standard::execute_standard_grouping;
use super::*;
use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::HashAggExec;
use crate::pool::MorselThreadPool;

struct Component {
    low: i64,
    high: i64,
    splits: Vec<IoMorsel>,
}

fn components(
    table: &dyn TableSource,
    morsels: &[IoMorsel],
    key: usize,
    drivers: usize,
) -> Option<Vec<Component>> {
    let mut ranges = morsels
        .iter()
        .map(|split| {
            let (lo, hi) = table.replayable_integer_bounds(split, key)?;
            (lo <= hi).then_some((lo, hi, split))
        })
        .collect::<Option<Vec<_>>>()?;
    ranges.sort_unstable_by_key(|&(lo, hi, _)| (lo, hi));
    let mut result: Vec<Component> = Vec::new();
    for (low, high, split) in ranges {
        if let Some(last) = result.last_mut().filter(|c| low <= c.high) {
            last.high = last.high.max(high);
            last.splits.push(split.clone());
        } else {
            result.push(Component {
                low,
                high,
                splits: vec![split.clone()],
            });
        }
    }
    // One sprawling component would serialize the scan. Keep the regular parallel
    // aggregation when ownership offers insufficient independent work.
    let largest = result.iter().map(|c| c.splits.len()).max()?;
    (result.len() >= drivers.max(2) && largest <= morsels.len().div_ceil(drivers.max(2)))
        .then_some(result)
}

pub(crate) struct Ownership<'a> {
    component: &'a Component,
    contradicted: &'a AtomicBool,
}

impl Ownership<'_> {
    pub(crate) fn accepts(&self, batch: &RowVector) -> bool {
        let range = self.component.low..=self.component.high;
        let ok = match batch.column(0) {
            Vector::Flat(FlatVector::Int32 { values, nulls }) => {
                nulls
                    .as_ref()
                    .is_none_or(|v| v.count_ones() == values.len())
                    && values.iter().all(|&v| range.contains(&i64::from(v)))
            }
            Vector::Flat(FlatVector::Int64 { values, nulls }) => {
                nulls
                    .as_ref()
                    .is_none_or(|v| v.count_ones() == values.len())
                    && values.iter().all(|v| range.contains(v))
            }
            _ => false,
        };
        if !ok {
            self.contradicted.store(true, Ordering::Relaxed);
        }
        ok
    }
}

type RangeOutput = (
    BatchStream,
    ExecutionProfileNode,
    Option<Arc<OperatorMetrics>>,
);

pub(super) fn try_execute(
    source: &PipelineSource,
    agg: &HashAggExec,
    expressions: &[Expr],
    filter: Option<&FilterOp>,
    name: &str,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<RangeOutput>, ExecError> {
    let PipelineSource::Table {
        scan_table,
        scan_pass,
        rf_meta,
        source: table,
        morsels: ScanMorsels::Fixed(morsels),
        output_schema,
        infallible_filters,
        metrics,
        name: scan_name,
        topn: None,
    } = source
    else {
        return Ok(None);
    };
    let [key] = agg.group_exprs.as_slice() else {
        return Ok(None);
    };
    let Some(slot) = bare_column_index(key, output_schema) else {
        return Ok(None);
    };
    // Retry is local to the already planned, replayable scan, with no stage leases
    // or volatile arguments. A cross-worker final group cannot be proven here for
    // Single mode, whereas Partial mode only aggregates this worker's fixed morsels
    // and relies on the downstream Final merge for any cross-worker boundary keys.
    let worker_disallowed = match agg.mode {
        HashAggMode::Single => ctx.worker_shard.is_some() || ctx.stage_split_policy.is_some(),
        HashAggMode::Partial => filter.is_some(),
        _ => true,
    };
    if worker_disallowed
        || !matches!(
            output_schema.field(slot).data_type,
            DataType::Int32 | DataType::Int64
        )
        || !agg.agg_specs.iter().all(|a| {
            matches!(
                a.func,
                AggFunc::Count | AggFunc::Sum | AggFunc::Min | AggFunc::Max
            ) && !a.distinct
                && a.order_by.is_empty()
                && a.filter_expr.is_none()
                && a.arg_expr
                    .as_ref()
                    .is_none_or(|expr| bare_column_index(expr, output_schema).is_some())
                && (a.func == AggFunc::Count
                    || a.input_type.is_integer()
                    || matches!(
                        a.input_type,
                        DataType::Decimal(..) | DataType::Date32 | DataType::TimestampMicros
                    ))
        })
    {
        return Ok(None);
    }
    // Split handles, sorted bounds, component descriptors and per-component result
    // slots coexist until the attempt is validated; the source's splits are already owned.
    let mut plan_charge = MemoryReservation::new(ctx.memory_pool.clone(), "Group range plan");
    let per_split = size_of::<(i64, i64, &IoMorsel)>()
        + 2 * size_of::<Component>()
        + 4 * size_of::<IoMorsel>()
        + 3 * size_of::<BatchStream>();
    if morsels.len() < ctx.config.num_drivers.max(2)
        || plan_charge
            .try_grow(morsels.len().saturating_mul(per_split))
            .is_err()
    {
        return Ok(None);
    }
    let Some(domains) = components(table.as_ref(), morsels, slot, ctx.config.num_drivers) else {
        return Ok(None);
    };
    let local = Arc::new(
        HashAggExec::new(
            agg.group_exprs.clone(),
            expressions,
            output_schema,
            agg.mode.clone(),
            agg.output_schema.clone(),
            1,
            OperatorMetrics::new_arc(),
        )?
        .with_memory_pool(ctx.memory_pool.as_ref())
        .with_fast_paths(&ctx.config.fast_paths),
    );
    let scan_metrics = OperatorMetrics::new_arc();
    let filter = filter.map(|filter| filter.clone_with_metrics(OperatorMetrics::new_arc()));
    let config = ctx.config.clone().with_num_drivers(1);
    let single = ExecutionContext {
        config: &config,
        ..ctx.clone()
    };
    let _stage = ctx.config.scan_byte_budget.enter_stage();
    let retry = AtomicBool::new(false);
    let trial = scan_pass.as_ref().map(goose_vector::ScanPass::replay);
    let chunks = MorselThreadPool::global().map(domains.len(), ctx.config.num_drivers, |i| {
        if retry.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let domain = &domains[i];
        let source = PipelineSource::Table {
            scan_table: scan_table.clone(),
            scan_pass: trial.clone(),
            rf_meta: rf_meta.clone(),
            source: table.clone(),
            morsels: ScanMorsels::Fixed(domain.splits.clone()),
            output_schema: output_schema.clone(),
            infallible_filters: *infallible_filters,
            metrics: scan_metrics.clone(),
            name: scan_name.clone(),
            topn: None,
        };
        let owner = Ownership {
            component: domain,
            contradicted: &retry,
        };
        match execute_standard_grouping(
            local.clone(),
            source,
            vec![],
            filter.as_ref(),
            Some(&owner),
            false,
            &single,
        ) {
            Ok((_, batch, _)) => Ok(Some(batch)),
            Err(e) if matches!(e.code, ErrorCode::MemoryLimitExceeded | ErrorCode::Overflow) => {
                // Retry on the ordinary path, which can spill and combine keys across
                // components if an input certificate or a resource estimate was wrong.
                retry.store(true, Ordering::Relaxed);
                Ok(None)
            }
            Err(e) => Err(e),
        }
    });
    let chunks = chunks
        .into_iter()
        .collect::<exn::Result<Vec<_>, ExecError>>()?;
    ctx.check_cancelled()?;
    if retry.load(Ordering::Relaxed) {
        return Ok(None);
    }
    let mut scan = metrics.snapshot();
    scan.merge_from(&scan_metrics.snapshot());
    let source = ExecutionProfileNode {
        kind: Kind::Scan {
            table_name: scan_table.clone(),
        },
        rf_meta: rf_meta.clone(),
        operator: scan_name.clone(),
        metrics: scan,
        children: vec![],
    };
    let profile_kind = match agg.mode {
        HashAggMode::Partial => AggProfile::Partial,
        _ => AggProfile::Single,
    };
    let node = ExecutionProfileNode {
        kind: Kind::HashAgg(profile_kind),
        rf_meta: Default::default(),
        operator: format!("{name} [disjoint key ranges={}]", domains.len()),
        metrics: local.metrics.snapshot(),
        children: vec![source],
    };
    Ok(Some((
        BatchStream::concat(chunks.into_iter().flatten()),
        node,
        filter.map(|f| f.metrics),
    )))
}
