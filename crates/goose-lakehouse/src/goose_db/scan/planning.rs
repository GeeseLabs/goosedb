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

//! Stripe-level pruning, Bloom filter batching, and remote prefetch planning for
//! [`crate::goose_db::scan::GooseTableSource`].

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::Ordering;

use exn::Result;
use goose_function::predicate::EarlyPredicate;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::IoMorsel;
use goose_vector::RuntimeFilter;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use roaring::RoaringTreemap;

use crate::IoError;
use crate::goose_db::catalog::ColumnViewStatsExt as _;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::paged::PAGE_ROWS;
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::empty_string_pruned_by_length_range;
use crate::goose_db::paged::length_range_pruned_by_predicates;
use crate::goose_db::paged::page_pruned_by_length_predicates;
use crate::goose_db::paged::predicates_supported_by_offsets;
use crate::goose_db::root::LocationReader;
use crate::goose_db::scan::GooseFilterStage;
use crate::goose_db::scan::GooseMorsel;
use crate::goose_db::scan::GooseMorselLease;
use crate::goose_db::scan::GooseMorselSourceCtx;
use crate::goose_db::scan::GooseTableSource;
use crate::goose_db::scan::SharedStripeMeta;
use crate::goose_db::scan::SortedStripeBounds;
use crate::goose_db::scan::extract_ordered_i128_bounds;
use crate::goose_db::scan::prefetch::check_coalesce_whole_col;
use crate::goose_db::scan::prefetch::estimate_col_selectivity;
use crate::goose_db::scan::with_goose_delete_positions;
use crate::goose_db::skip_index::bloom_can_prune;
use crate::goose_db::skip_index::bloom_excludes;
use crate::goose_db::stripe::BlockSpan;
use crate::parquet_reader::prefetch::MorselPrefetchHub;
use crate::parquet_reader::prefetch::ObjectStoreScanMode;
use crate::parquet_reader::prefetch::PrefetchMorselTicket;
use crate::parquet_reader::prefetch::RgPrefetchPlan;
use crate::table_source::AdaptiveFilterFeedback;

/// A split planned by [`GooseTableSource::plan_morsels_with_shared_state`] and the index of
/// its remote prefetch plan.
pub(crate) type PlannedGooseMorsel = (IoMorsel, Option<usize>);

/// Scan-level query inputs for planning `.goose` stripes.
pub(crate) struct GooseScanPlanInput<'a> {
    pub(crate) projection: Option<&'a [usize]>,
    pub(crate) scan_fields: Option<&'a [goose_ir::ScanField]>,
    pub(crate) filter_scan_fields: Option<&'a [goose_ir::ScanField]>,
    pub(crate) filters: &'a [Expr],
    pub(crate) runtime_filters: &'a [RuntimeFilter],
    pub(crate) drivers: usize,
    pub(crate) prefetch_limit: Option<usize>,
}

/// Shared per-scan planning accumulators and stripe skip predicate.
pub(crate) struct StripePlanContext<'a> {
    pub(crate) filter_feedback: Option<&'a Arc<AdaptiveFilterFeedback>>,
    pub(crate) prefetch_plans: &'a mut Vec<RgPrefetchPlan>,
    pub(crate) skip_stripe: &'a mut dyn FnMut(usize, u64, u64) -> Result<bool, IoError>,
}

/// Selectivity below which a remote prefetch of a stripe whose payload spans more than one
/// coalesced request reads filter columns first and fetches payload pages with surviving rows.
const SELECTIVE_PAYLOAD_DEFERRAL: f64 = 0.30;

/// Largest Bloom filter read of one stripe, and the unit of the planning reads in flight.
const MAX_BLOOM_READ_BATCH_BYTES: usize = 8 << 20;

/// Batches of Bloom filter reads requested concurrently, which bounds the filter bytes held at
/// once while a scan with many stripes is planned.
fn bloom_read_batches_in_flight(parallelism: usize) -> usize {
    (parallelism / 2).clamp(2, 16)
}

/// First row of `page` in `gm`'s stripe when every page holds `page_rows` rows except the last.
pub(crate) fn page_start_row(gm: &GooseMorsel, page_rows: usize, page: usize) -> usize {
    page.saturating_mul(page_rows).min(gm.num_rows)
}

impl GooseTableSource {
    /// Builds the combined filter schema (`base_schema ++ derived_scan_fields`) and a slot map
    /// translating each schema slot back to `(orig_base_col, ColumnProjection)`.
    pub(crate) fn build_sub_column_filter_schema(
        &self,
        scan_fields: &[goose_ir::ScanField],
        filter_scan_fields: &[goose_ir::ScanField],
    ) -> (Schema, Vec<(usize, goose_ir::ColumnProjection)>) {
        let mut fields = self.schema.fields.to_vec();
        let mut slot_map: Vec<(usize, goose_ir::ColumnProjection)> = (0..self.schema.len())
            .map(|i| (i, goose_ir::ColumnProjection::Full))
            .collect();
        for sf in scan_fields.iter().chain(filter_scan_fields) {
            if sf.projection != goose_ir::ColumnProjection::Full
                && self.supports_sub_column_projection(sf.col, sf.projection)
                && let Some(base) = self.schema.fields.get(sf.col)
                && let Ok(derived) = sf.projection.field_for(base, &self.name, sf.id)
            {
                fields.push(derived);
                slot_map.push((sf.col, sf.projection));
            }
        }
        (Schema::new(fields), slot_map)
    }

    /// Completes a split planned by [`Self::plan_morsels_with_shared_state`] with its
    /// prefetch ticket and the Iceberg position deletes of its file.
    pub(crate) fn finish_planned_morsel(
        morsel: &IoMorsel,
        ticket: Option<Arc<PrefetchMorselTicket>>,
        delete_positions: Option<&Arc<RoaringTreemap>>,
    ) -> Result<IoMorsel, IoError> {
        let gm = morsel
            .downcast_custom::<GooseMorsel>()
            .ok_or_else(|| IoError::internal("Expected a planned Goose morsel"))?;
        if let Some(ticket) = ticket {
            gm.lease.attach_prefetch(ticket);
        }
        let next = morsel.clone();
        Ok(match delete_positions {
            Some(deleted) => {
                with_goose_delete_positions(&next, Arc::clone(deleted)).unwrap_or(next)
            }
            None => next,
        })
    }

    /// Reads the Bloom filters named by `probes` (`(stripe position, span, local column,
    /// predicates)`) and returns, for each of `stripes` positions, whether a filter proves that
    /// no row of the stripe matches. One stripe's filters separated by at most the coalescing
    /// gap are read by one request; a request never bridges two stripes, whose column data lie
    /// between their filters. Requests are issued concurrently in waves of at most
    /// `BLOOM_READ_BATCHES_IN_FLIGHT` batches of `MAX_BLOOM_READ_BATCH_BYTES`. A filter whose
    /// bytes do not match their checksum or format prunes nothing.
    fn probe_bloom_filters(
        &self,
        probes: &[(usize, usize, BlockSpan, usize, &[EarlyPredicate])],
        stripes: usize,
        schema: &Schema,
    ) -> Result<Vec<bool>, IoError> {
        let mut pruned = vec![false; stripes];
        if probes.is_empty() {
            return Ok(pruned);
        }
        let mut order: Vec<usize> = (0..probes.len()).collect();
        order.sort_by_key(|&i| (probes[i].1, probes[i].0, probes[i].2.offset));
        // Coalesce per-(file_idx, stripe position) probe spans via `CoalescedReadPlan`.
        let mut reads: Vec<(usize, u64, usize)> = Vec::new();
        let mut probe_plans: Vec<(
            usize,
            usize,
            goose_io::coalesce::CoalescedReadPlan,
            Vec<usize>,
        )> = Vec::new();
        let mut i = 0usize;
        while i < order.len() {
            let file_idx = probes[order[i]].1;
            let pos = probes[order[i]].0;
            let gap = self.coalesce_gap_for(&self.files[file_idx].reader, false);
            let policy = goose_io::coalesce::CoalescePolicy::gap_bounded(
                gap,
                MAX_BLOOM_READ_BATCH_BYTES as u64,
            );
            let mut group_probes = Vec::new();
            let mut group_spans = Vec::new();
            while i < order.len() && probes[order[i]].1 == file_idx && probes[order[i]].0 == pos {
                let probe_idx = order[i];
                let span = &probes[probe_idx].2;
                group_probes.push(probe_idx);
                group_spans.push((span.offset, span.compressed_len as usize));
                i += 1;
            }
            let plan = goose_io::coalesce::CoalescedReadPlan::build(&group_spans, policy)?;
            let base = reads.len();
            for phys in plan.physical_ranges() {
                reads.push((file_idx, phys.start, phys.len));
            }
            probe_plans.push((base, plan.physical_ranges().len(), plan, group_probes));
        }
        let mut buffers = Vec::with_capacity(reads.len());
        let mut rest = &reads[..];
        let max_wave_bytes = MAX_BLOOM_READ_BATCH_BYTES
            * bloom_read_batches_in_flight(self.host.available_parallelism());
        while !rest.is_empty() {
            let file_idx = rest[0].0;
            let mut wave_bytes = 0usize;
            let count = rest
                .iter()
                .take_while(|(f, _, len)| {
                    if *f != file_idx {
                        return false;
                    }
                    wave_bytes = wave_bytes.saturating_add(*len);
                    wave_bytes <= max_wave_bytes
                })
                .count()
                .max(1);
            let (wave, tail) = rest.split_at(count);
            rest = tail;
            let ranges: Vec<(u64, usize)> = wave.iter().map(|&(_, off, len)| (off, len)).collect();
            let opened = &self.files[file_idx];
            // Remote reads of the wave's ranges are requested concurrently.
            let (filters, bytes_read) =
                opened
                    .reader
                    .read_ranges_coalesced_with_gap(&opened.location, &ranges, 0)?;
            self.scan_metrics
                .bytes_read
                .fetch_add(bytes_read, Ordering::Relaxed);
            buffers.extend(filters);
        }
        for (base, count, plan, group_probes) in probe_plans {
            let group_bufs = &buffers[base..base + count];
            let filters = plan.scatter(group_bufs)?;
            for (filter, probe_idx) in filters.into_iter().zip(group_probes) {
                let (pos, _, span, local_col, preds) = &probes[probe_idx];
                if filter.len() != span.compressed_len as usize {
                    exn::bail!(IoError::data_corruption("Short Goose Bloom filter read"));
                }
                if !pruned[*pos]
                    && span.verify(&filter).is_ok()
                    && bloom_excludes(&filter, &schema.field(*local_col).data_type, preds)
                {
                    pruned[*pos] = true;
                }
            }
        }
        Ok(pruned)
    }

    /// A view of this table whose columns are named `names`, for a scan that addresses the
    /// stored columns by other names. Splits planned through the view read through either.
    pub(crate) fn with_field_names(&self, names: &[&str]) -> Result<Self, IoError> {
        if names.len() != self.schema.len() {
            exn::bail!(IoError::internal(
                "Goose column names do not match the schema"
            ));
        }
        let schema = Schema::new(
            self.schema
                .fields
                .iter()
                .zip(names)
                .map(|(field, &name)| {
                    let mut field = field.clone();
                    field.name = name.to_owned();
                    field
                })
                .collect(),
        );
        let col_count = schema.len();
        Ok(Self {
            host: Arc::clone(&self.host),
            name: self.name.clone(),
            keys: self.keys.clone(),
            files: self.files.clone(),
            pre_pruned: self.pre_pruned,
            schema,
            total_rows: self.total_rows,
            total_storage_bytes: self.total_storage_bytes,
            column_summaries: self.column_summaries.clone(),
            write_options: self.write_options.clone(),
            scan_options: self.scan_options.clone(),
            credentials: self.credentials.clone(),
            scan_metrics: Arc::clone(&self.scan_metrics),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
        })
    }

    /// Rows per page and the page range of a split whose unread pages drivers can divide:
    /// its needed columns share one page layout, no prefetch ticket holds its bytes, and
    /// stripe metadata does not answer it.
    pub(crate) fn tail_pages(&self, gm: &GooseMorsel) -> Option<(usize, usize, usize)> {
        if !self.keys.iter().any(|k| k == &gm.location)
            || gm.prefetch().is_some()
            || gm.is_instant_count_star()
            || gm.needed_cols.is_empty()
            || (gm.stages.is_empty()
                && gm.pushed_agg.is_none()
                && gm.active_output_local_cols().is_empty())
        {
            return None;
        }
        let sv = gm.file.stripe(gm.stripe_idx).ok()?;
        let mut page_count = None;
        for &col in &gm.needed_cols {
            let pages = sv.column(col).ok()?.paged_meta().ok()?.page_count as usize;
            if *page_count.get_or_insert(pages) != pages {
                return None;
            }
        }
        let page_count = page_count?;
        let page_rows = self.write_options.page_rows.unwrap_or(PAGE_ROWS);
        if page_rows == 0 || gm.num_rows.div_ceil(page_rows) != page_count {
            return None;
        }
        let (start, end) = gm.page_range.unwrap_or((0, page_count));
        (start + 1 < end && end <= page_count).then_some((page_rows, start, end))
    }

    /// Plans the splits of this table as one file of a larger scan. Remote prefetch plans are
    /// appended to `prefetch_plans`, which the caller serves from one hub; each split carries
    /// the index of its plan and must be completed by [`Self::finish_planned_morsel`].
    /// `filter_feedback` is shared with the scan's other files when their column indices
    /// match this table's. `skip_stripe(stripe_idx, first_row, rows)` prunes stripes the
    /// caller proves empty, such as stripes whose rows are all deleted.
    pub(crate) fn plan_morsels_with_shared_state(
        &self,
        input: GooseScanPlanInput<'_>,
        ctx: StripePlanContext<'_>,
    ) -> Result<(Vec<PlannedGooseMorsel>, ScanPlanStats), IoError> {
        self.plan_stripes(input, ctx, None)
    }

    /// Plans this table's splits, of only the stripes that `owned` marks by position when it
    /// is given, and serves their remote prefetch plans from one hub.
    pub(crate) fn plan_owned_stripes(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        owned: Option<&[bool]>,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut prefetch_plans = Vec::new();
        let (planned, stats) = self.plan_stripes(
            GooseScanPlanInput {
                projection: req.projection,
                scan_fields: req.scan_fields,
                filter_scan_fields: req.filter_scan_fields,
                filters: req.filters,
                runtime_filters: req.runtime_filters,
                drivers: req.drivers.unwrap_or(1),
                prefetch_limit: req.prefetch_limit,
            },
            StripePlanContext {
                filter_feedback: None,
                prefetch_plans: &mut prefetch_plans,
                skip_stripe: &mut |_, _, _| Ok(false),
            },
            owned,
        )?;
        let scan_opts = self.scan_options.with_prefetch_limit(req.prefetch_limit);
        let hub = self.files.first().and_then(|f| match &f.reader {
            LocationReader::Remote(store) if !prefetch_plans.is_empty() => {
                Some(MorselPrefetchHub::new_deferred(
                    Arc::clone(store),
                    scan_opts.clone(),
                    prefetch_plans,
                ))
            }
            _ => None,
        });
        let morsels = planned
            .into_iter()
            .map(|(morsel, slot)| {
                let ticket = hub
                    .as_ref()
                    .zip(slot)
                    .map(|(hub, slot)| hub.new_ticket(slot));
                Self::finish_planned_morsel(&morsel, ticket, None)
            })
            .collect::<Result<_, _>>()?;
        Ok((morsels, stats))
    }

    /// Plans the splits of [`Self::plan_morsels_with_shared_state`], of only the stripes that
    /// `owned` marks by position when it is given. Stripe counts then cover only the owned
    /// stripes, without the stripes pruned before planning, and only owned stripes read their
    /// Bloom filters.
    fn plan_stripes(
        &self,
        input: GooseScanPlanInput<'_>,
        ctx: StripePlanContext<'_>,
        owned: Option<&[bool]>,
    ) -> Result<(Vec<PlannedGooseMorsel>, ScanPlanStats), IoError> {
        let GooseScanPlanInput {
            projection,
            scan_fields,
            filter_scan_fields,
            filters,
            runtime_filters,
            drivers,
            prefetch_limit,
        } = input;
        let StripePlanContext {
            filter_feedback,
            prefetch_plans,
            skip_stripe,
        } = ctx;
        let active_scan_fields = scan_fields.filter(|sfs| !sfs.is_empty());
        let active_filter_scan_fields = filter_scan_fields.filter(|sfs| !sfs.is_empty());
        let (filter_schema, filter_slot_map) =
            if active_scan_fields.is_some() || active_filter_scan_fields.is_some() {
                self.build_sub_column_filter_schema(
                    active_scan_fields.unwrap_or(&[]),
                    active_filter_scan_fields.unwrap_or(&[]),
                )
            } else {
                (
                    self.schema.clone(),
                    (0..self.schema.len())
                        .map(|i| (i, goose_ir::ColumnProjection::Full))
                        .collect(),
                )
            };
        let mut combined = filters.to_vec();
        combined.extend(
            runtime_filters
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(&self.schema)),
        );
        let eligible: Vec<_> = filters
            .iter()
            .filter(|expr| {
                crate::parquet_reader::parquet_supports_exact_filter(&filter_schema, expr)
            })
            .cloned()
            .collect();
        let raw_predicates = crate::parquet_reader::collect_table_early_predicates(
            &filter_schema,
            runtime_filters,
            &eligible,
        );
        let mut predicates: Vec<(usize, goose_ir::ColumnProjection, Vec<EarlyPredicate>)> =
            raw_predicates
                .into_iter()
                .filter_map(|(slot, preds)| {
                    let &(orig_col, proj) = filter_slot_map.get(slot)?;
                    Some((orig_col, proj, preds))
                })
                .collect();
        let (projection, output_projections, output_schema) = match active_scan_fields {
            Some(sfs) => {
                let mut proj_cols = Vec::with_capacity(sfs.len());
                let mut out_fields = Vec::with_capacity(sfs.len());
                let mut has_derived = false;
                for sf in sfs {
                    if sf.col >= self.schema.len()
                        || !self.supports_sub_column_projection(sf.col, sf.projection)
                    {
                        exn::bail!(IoError::invalid_sql("Invalid Goose sub-column projection"));
                    }
                    let base = self.schema.field(sf.col);
                    let out_field = sf
                        .projection
                        .field_for(base, &self.name, sf.id)
                        .map_err(IoError::from)?;
                    proj_cols.push(sf.col);
                    out_fields.push(out_field);
                    has_derived |= sf.projection != goose_ir::ColumnProjection::Full;
                }
                let out_projs = if has_derived {
                    sfs.iter().map(|sf| sf.projection).collect()
                } else {
                    Vec::new()
                };
                (proj_cols, out_projs, Arc::new(Schema::new(out_fields)))
            }
            None => {
                let projection = projection
                    .map(<[usize]>::to_vec)
                    .unwrap_or_else(|| (0..self.schema.len()).collect());
                let fields =
                    projection
                        .iter()
                        .map(|&i| {
                            self.schema.fields.get(i).cloned().ok_or_else(|| {
                                IoError::invalid_sql("Invalid Goose scan projection")
                            })
                        })
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                (projection, Vec::new(), Arc::new(Schema::new(fields)))
            }
        };
        let mut needed = projection.clone();
        needed.extend(predicates.iter().map(|(orig_col, _, _)| *orig_col));
        needed.sort_unstable();
        needed.dedup();
        let local = |i: &usize| needed.binary_search(i).expect("planned column");
        let projection = projection.iter().map(local).collect::<Vec<_>>();
        for (i, _, _) in &mut predicates {
            *i = local(i);
        }
        let schema = Arc::new(Schema::new(
            needed
                .iter()
                .map(|&i| self.schema.field(i).clone())
                .collect(),
        ));
        let num_stripes = self.total_stripes();
        let mut stripe_locs = Vec::with_capacity(num_stripes);
        let mut stripe_row_offsets = Vec::with_capacity(num_stripes);
        for (file_idx, f) in self.files.iter().enumerate() {
            let mut row_acc = 0u64;
            for local_idx in 0..f.file.num_stripes() {
                stripe_locs.push((file_idx, local_idx));
                stripe_row_offsets.push(row_acc);
                row_acc = row_acc
                    .checked_add(f.file.stripe(local_idx)?.num_rows())
                    .ok_or_else(|| IoError::data_corruption("Goose stripe row offset overflow"))?;
            }
        }
        let is_owned = |s_idx: usize| owned.is_none_or(|owned| owned[s_idx]);
        let pre_pruned = if owned.is_some() { 0 } else { self.pre_pruned };
        let owned_stripes = owned.map_or(num_stripes, |owned| {
            owned.iter().filter(|&&own| own).count()
        });
        let mut stats = ScanPlanStats {
            total_files: owned_stripes.saturating_add(pre_pruned),
            pruned_files: pre_pruned,
            ..Default::default()
        };
        struct SurvivingStripe {
            file_idx: usize,
            local_idx: usize,
            stripe_id: u64,
            stripe_row_offset: u64,
            num_rows: usize,
            est_bytes: u64,
            /// Common page count across all needed columns when every needed column uses `Paged`
            /// layout with `>= 2` pages (eligible for sub-stripe page-range morsel splitting).
            split_pages: Option<usize>,
        }
        // Narrow the stripe scan window in O(log S) when any conjunctive predicate targets a
        // column with monotonic non-decreasing stripe bounds.
        let mut stripe_lo = 0usize;
        let mut stripe_hi = num_stripes;
        let mut bounds_for_pages: Option<&SortedStripeBounds> = None;
        if num_stripes >= 8 && !predicates.is_empty() {
            for (local_col, proj, preds) in &predicates {
                if *proj != goose_ir::ColumnProjection::Full {
                    continue;
                }
                let orig_col = needed[*local_col];
                let col_type = &self.schema.field(orig_col).data_type;
                let Some((lo_b, hi_b)) = extract_ordered_i128_bounds(preds, col_type) else {
                    continue;
                };
                if let Some(sb) = self.sorted_stripe_bounds(orig_col) {
                    bounds_for_pages = Some(sb);
                    if let (Some(l), Some(h)) = (lo_b, hi_b)
                        && l > h
                    {
                        stripe_lo = num_stripes;
                        stripe_hi = num_stripes;
                        break;
                    }
                    if let Some(l) = lo_b {
                        let c_lo = sb.maxs.partition_point(|&mx| mx < l);
                        stripe_lo = stripe_lo.max(c_lo);
                    }
                    if let Some(h) = hi_b {
                        let c_hi = sb.mins.partition_point(|&mn| mn <= h);
                        stripe_hi = stripe_hi.min(c_hi);
                    }
                    if stripe_lo >= stripe_hi {
                        stripe_lo = num_stripes;
                        stripe_hi = num_stripes;
                        break;
                    }
                }
            }
        }
        if let Some(sb) = bounds_for_pages {
            let (skipped_stripes, skipped_pages) = match owned {
                None => (
                    stripe_lo + (num_stripes - stripe_hi),
                    sb.prefix_pages[stripe_lo]
                        + (sb.prefix_pages[num_stripes] - sb.prefix_pages[stripe_hi]),
                ),
                Some(_) => (0..stripe_lo)
                    .chain(stripe_hi..num_stripes)
                    .filter(|&s| is_owned(s))
                    .fold((0, 0), |(stripes, pages), s| {
                        (
                            stripes + 1,
                            pages + sb.prefix_pages[s + 1] - sb.prefix_pages[s],
                        )
                    }),
            };
            if skipped_stripes > 0 {
                stats.pruned_files += skipped_stripes;
                if skipped_pages > 0 {
                    self.scan_metrics
                        .total_pages
                        .fetch_add(skipped_pages, Ordering::Relaxed);
                    self.scan_metrics
                        .pruned_pages
                        .fetch_add(skipped_pages, Ordering::Relaxed);
                }
            }
        }

        // Zone maps first; stripes they keep read the Bloom filters of columns with equality or
        // `IN` predicates, in batches, and only then.
        let bloom_cols: Vec<_> = predicates
            .iter()
            .filter(|(local_col, proj, preds)| {
                *proj == goose_ir::ColumnProjection::Full
                    && bloom_can_prune(&schema.field(*local_col).data_type, preds)
            })
            .collect();
        let mut kept = Vec::with_capacity(stripe_hi.saturating_sub(stripe_lo));
        let mut bloom_probes = Vec::new();
        for s_idx in (stripe_lo..stripe_hi).filter(|&s| is_owned(s)) {
            let (file_idx, local_idx) = stripe_locs[s_idx];
            let file_view = &self.files[file_idx].file;
            let sv = file_view.stripe(local_idx)?;
            let mut zone_pruned = self.prune(sv, &combined)?;
            let mut length_pruned = false;
            if !zone_pruned && !predicates.is_empty() {
                for (local_col, proj, preds) in &predicates {
                    let orig_col = needed[*local_col];
                    let col_v = sv.column(orig_col).into_io()?;
                    let col_nulls = col_v.null_count();
                    let s_rows = sv.num_rows();
                    let pruned_by_stripe_len = match proj {
                        goose_ir::ColumnProjection::ByteLen
                        | goose_ir::ColumnProjection::CharLen => {
                            let char_len = *proj == goose_ir::ColumnProjection::CharLen;
                            if let Some(lr) = file_view.stripe_length_range(local_idx, orig_col) {
                                length_range_pruned_by_predicates(
                                    lr, col_nulls, s_rows, char_len, preds,
                                )
                            } else {
                                col_nulls == s_rows
                                    && crate::goose_db::skip_index::predicates_reject_nulls(preds)
                            }
                        }
                        goose_ir::ColumnProjection::Full => file_view
                            .stripe_length_range(local_idx, orig_col)
                            .is_some_and(|lr| {
                                empty_string_pruned_by_length_range(
                                    lr,
                                    col_nulls,
                                    s_rows,
                                    &schema.field(*local_col).data_type,
                                    preds,
                                )
                            }),
                        goose_ir::ColumnProjection::IsValid => false,
                    };
                    if pruned_by_stripe_len {
                        zone_pruned = true;
                        length_pruned = true;
                        break;
                    }
                    // When PGI1 already arrived in the 64 KiB tail fetch, prune stripes whose
                    // individual pages are all rejected by length bounds before Bloom/prefetch I/O.
                    if matches!(
                        proj,
                        goose_ir::ColumnProjection::ByteLen | goose_ir::ColumnProjection::CharLen
                    ) && let Ok(p) = col_v.paged_meta()
                        && let Ok(Some(idx_bytes)) =
                            file_view.cached_page_index_bytes(&p.page_index)
                        && let Ok(idx) = PageIndex::decode(&idx_bytes, p.page_count, p.data_len)
                        && !idx.pages.is_empty()
                        && idx.pages.iter().all(|page| {
                            page_pruned_by_length_predicates(
                                page,
                                *proj == goose_ir::ColumnProjection::CharLen,
                                preds,
                            )
                        })
                    {
                        zone_pruned = true;
                        length_pruned = true;
                        break;
                    }
                }
            }
            if !zone_pruned {
                for &(local_col, _, preds) in &bloom_cols {
                    if let Some(span) = sv.column(needed[*local_col]).into_io()?.bloom_span() {
                        bloom_probes.push((
                            kept.len(),
                            file_idx,
                            span,
                            *local_col,
                            preds.as_slice(),
                        ));
                    }
                }
            }
            kept.push((s_idx, file_idx, local_idx, zone_pruned, length_pruned));
        }
        let bloom_pruned = self.probe_bloom_filters(&bloom_probes, kept.len(), &schema)?;

        let mut projected_local_set = vec![false; needed.len()];
        let mut full_projected_local_set = vec![false; needed.len()];
        for (slot, &p) in projection.iter().enumerate() {
            projected_local_set[p] = true;
            let out_proj = output_projections
                .get(slot)
                .copied()
                .unwrap_or(goose_ir::ColumnProjection::Full);
            if out_proj == goose_ir::ColumnProjection::Full {
                full_projected_local_set[p] = true;
            }
        }
        let is_valid_only_local: Vec<bool> = (0..needed.len())
            .map(|lc| {
                let has_any_ref =
                    projected_local_set[lc] || predicates.iter().any(|(c, _, _)| *c == lc);
                if !has_any_ref {
                    return false;
                }
                let out_all_valid = projection.iter().enumerate().all(|(slot, &p)| {
                    p != lc
                        || output_projections.get(slot).copied()
                            == Some(goose_ir::ColumnProjection::IsValid)
                });
                let pred_all_valid = predicates
                    .iter()
                    .filter(|(c, _, _)| *c == lc)
                    .all(|(_, proj, _)| *proj == goose_ir::ColumnProjection::IsValid);
                out_all_valid && pred_all_valid
            })
            .collect();
        let offsets_only_local: Vec<bool> = (0..needed.len())
            .map(|lc| {
                let has_any_ref =
                    projected_local_set[lc] || predicates.iter().any(|(c, _, _)| *c == lc);
                has_any_ref
                    && !full_projected_local_set[lc]
                    && predicates
                        .iter()
                        .filter(|(c, _, _)| *c == lc)
                        .all(|(_, proj, ps)| {
                            *proj != goose_ir::ColumnProjection::Full
                                || predicates_supported_by_offsets(ps, &schema.field(lc).data_type)
                        })
            })
            .collect();
        let mut surviving = Vec::with_capacity(kept.len());
        for (pos, &(s_idx, file_idx, local_idx, zone_pruned, length_pruned)) in
            kept.iter().enumerate()
        {
            let stripe_row_offset = stripe_row_offsets[s_idx];
            let sv = self.files[file_idx].file.stripe(local_idx)?;
            if zone_pruned
                || bloom_pruned[pos]
                || skip_stripe(s_idx, stripe_row_offset, sv.num_rows())?
            {
                stats.pruned_files += 1;
                if length_pruned {
                    self.scan_metrics
                        .stripes_pruned_by_length
                        .fetch_add(1, Ordering::Relaxed);
                }
                for c_idx in 0..sv.num_columns() {
                    if let Ok(p) = sv.column(c_idx).and_then(|c| c.paged_meta()) {
                        let p_cnt = u64::from(p.page_count);
                        self.scan_metrics
                            .total_pages
                            .fetch_add(p_cnt, Ordering::Relaxed);
                        self.scan_metrics
                            .pruned_pages
                            .fetch_add(p_cnt, Ordering::Relaxed);
                        if length_pruned {
                            self.scan_metrics
                                .pages_pruned_by_length
                                .fetch_add(p_cnt, Ordering::Relaxed);
                        }
                        break;
                    }
                }
                continue;
            }
            let mut est_bytes = 0u64;
            let mut split_pages: Option<usize> = None;
            let mut all_paged_splittable = !needed.is_empty();
            for (local_i, &col_i) in needed.iter().enumerate() {
                let col_v = sv.column(col_i).into_io()?;
                let col_bytes = if is_valid_only_local[local_i] {
                    let nulls = col_v.null_count();
                    if nulls == 0 || nulls == sv.num_rows() {
                        0
                    } else if let Some(off_span) = col_v.offsets_span() {
                        u64::from(off_span.compressed_len).saturating_add(col_v.page_index_bytes())
                    } else if let Ok(p) = col_v.paged_meta() {
                        p.data_len.saturating_add(col_v.page_index_bytes())
                    } else {
                        col_v.storage_bytes()
                    }
                } else if offsets_only_local[local_i]
                    && let Some(off_span) = col_v.offsets_span()
                {
                    u64::from(off_span.compressed_len).saturating_add(col_v.page_index_bytes())
                } else {
                    col_v.storage_bytes()
                };
                est_bytes = est_bytes.saturating_add(col_bytes);
                if all_paged_splittable {
                    if let Ok(p) = col_v.paged_meta() {
                        let pc = p.page_count as usize;
                        if pc == 0 {
                            all_paged_splittable = false;
                        } else if let Some(prev) = split_pages {
                            if prev != pc {
                                all_paged_splittable = false;
                            }
                        } else {
                            split_pages = Some(pc);
                        }
                    } else {
                        all_paged_splittable = false;
                    }
                }
            }
            stats.bytes_scanned = stats.bytes_scanned.saturating_add(est_bytes);
            surviving.push(SurvivingStripe {
                file_idx,
                local_idx,
                stripe_id: sv.stripe_id(),
                stripe_row_offset,
                num_rows: sv.num_rows() as usize,
                est_bytes,
                split_pages: all_paged_splittable.then_some(split_pages).flatten(),
            });
        }

        // Mirror Parquet's `parallel_row_group_threshold(drivers) = 2 * drivers`: when fewer
        // stripes survive than needed to saturate drivers, split paged stripes along aligned
        // page boundaries into disjoint `[p_start..p_end)` morsels.
        let target_morsels = if drivers <= 1 || drivers == usize::MAX {
            0
        } else {
            drivers.saturating_mul(2)
        };
        let is_single_stripe_eq_lookup = surviving.len() == 1
            && predicates.iter().any(|(_, proj, ps)| {
                *proj == goose_ir::ColumnProjection::Full
                    && ps.iter().any(|p| {
                        matches!(
                            p,
                            EarlyPredicate::Cmp {
                                op: goose_ir::BinaryOp::Eq,
                                ..
                            }
                        )
                    })
            });
        let split_stride: Option<usize> = if target_morsels > surviving.len()
            && !surviving.is_empty()
            && !is_single_stripe_eq_lookup
            && surviving
                .iter()
                .any(|s| s.split_pages.is_some_and(|p| p >= 2))
        {
            let total_pages: usize = surviving.iter().map(|s| s.split_pages.unwrap_or(1)).sum();
            let min_grain = if self.host_page_cache() { 1 } else { 4 };
            Some(total_pages.div_ceil(target_morsels).max(min_grain))
        } else {
            None
        };

        let mut morsels = Vec::with_capacity(surviving.len().max(target_morsels));
        let remote_prefetch = self.files.len() == 1
            && matches!(self.files[0].reader, LocationReader::Remote(_))
            && self.scan_options.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
            && !needed.is_empty()
            && !(surviving.len() == 1 && is_single_stripe_eq_lookup);
        let mut morsel_slot_ids: Vec<Option<usize>> =
            Vec::with_capacity(surviving.len().max(target_morsels));
        let filter_feedback = (!predicates.is_empty()).then(|| {
            filter_feedback.map_or_else(
                || AdaptiveFilterFeedback::new(self.schema.len()),
                Arc::clone,
            )
        });
        let scan_opts = self.scan_options.with_prefetch_limit(prefetch_limit);
        let source_ctxs: Vec<Arc<GooseMorselSourceCtx>> = self
            .files
            .iter()
            .map(|f| {
                Arc::new(GooseMorselSourceCtx {
                    reader: f.reader.clone(),
                    scan_options: scan_opts.clone(),
                    scan_metrics: Arc::clone(&self.scan_metrics),
                    scratch_pool: Arc::new(parking_lot::Mutex::new(Vec::new())),
                })
            })
            .collect();
        let memory = goose_vector::ContainerMemory::current_for_host(&self.host);
        let max_col_prefetch_bytes = scan_opts.effective_max_prefetch_bytes(memory.as_ref());

        for s in surviving {
            let opened = &self.files[s.file_idx];
            let source_ctx = &source_ctxs[s.file_idx];
            let sv = opened.file.stripe(s.local_idx)?;
            let mut stripe_stages = Vec::with_capacity(predicates.len());
            for (local_col, proj, preds) in &predicates {
                let orig_col = needed[*local_col];
                let col_type = &self.schema.field(orig_col).data_type;
                let is_projected = projected_local_set[*local_col];
                if *proj == goose_ir::ColumnProjection::Full
                    && !is_projected
                    && let Ok(col) = sv.column(orig_col)
                    && let Ok(st) = col.stats(col_type)
                    && crate::goose_db::scan::tautology::stripe_always_true_by_predicates(
                        &st,
                        s.num_rows as u64,
                        col_type,
                        preds,
                    )
                {
                    continue;
                }
                let is_unprojected_advisory = *proj == goose_ir::ColumnProjection::Full
                    && !is_projected
                    && preds
                        .iter()
                        .all(|p| matches!(p, EarlyPredicate::Runtime(rf) if rf.is_advisory()));
                let est_selectivity = if *proj == goose_ir::ColumnProjection::Full {
                    estimate_col_selectivity(sv, orig_col, col_type, preds)
                } else if *proj == goose_ir::ColumnProjection::IsValid {
                    sv.column(orig_col)
                        .ok()
                        .and_then(|c| c.stats(col_type).ok())
                        .and_then(|st| st.null_count)
                        .map_or(0.5, |nulls| {
                            let rows = (s.num_rows as u64).max(1);
                            let non_null_ratio = rows.saturating_sub(nulls) as f64 / rows as f64;
                            if preds.iter().any(|p| {
                                matches!(
                                    p,
                                    EarlyPredicate::Cmp {
                                        op: goose_ir::BinaryOp::Eq,
                                        lit: goose_ir::ScalarValue::Boolean(false)
                                    }
                                )
                            }) {
                                1.0 - non_null_ratio
                            } else {
                                non_null_ratio
                            }
                        })
                } else if preds.iter().any(|p| {
                    matches!(
                        p,
                        EarlyPredicate::Cmp {
                            op: goose_ir::BinaryOp::Eq,
                            ..
                        }
                    )
                }) {
                    0.1
                } else {
                    0.5
                };
                stripe_stages.push(GooseFilterStage {
                    local_col: *local_col,
                    orig_col,
                    projection: *proj,
                    est_selectivity,
                    is_unprojected_advisory,
                    preds: preds.clone(),
                });
            }
            stripe_stages.sort_by(|a, b| {
                a.est_selectivity
                    .total_cmp(&b.est_selectivity)
                    .then_with(|| a.orig_col.cmp(&b.orig_col))
            });

            let morsel_count = if stripe_stages.is_empty() && projection.is_empty() {
                1
            } else {
                match (split_stride, s.split_pages) {
                    (Some(stride), Some(p_cnt)) if p_cnt > stride => p_cnt.div_ceil(stride),
                    _ => 1,
                }
            };
            let slot_id = if remote_prefetch {
                let mut active_local_cols = Vec::with_capacity(needed.len());
                for st in &stripe_stages {
                    if !active_local_cols.contains(&st.local_col) {
                        active_local_cols.push(st.local_col);
                    }
                }
                for &p in &projection {
                    if !active_local_cols.contains(&p) {
                        active_local_cols.push(p);
                    }
                }
                let selectivity = stripe_stages
                    .iter()
                    .map(|st| st.est_selectivity)
                    .product::<f64>();
                let expected_surviving = selectivity * (s.num_rows as f64);
                // Selective filters read their columns first; payload pages are fetched
                // once rows survive, or with the slot when observed pass rates predict
                // surviving rows. Withholding payload costs another request, so a stripe
                // expected to keep rows withholds it only when the payload spans more than
                // one coalesced request anyway.
                let payload_bytes = projection
                    .iter()
                    .filter(|&&lc| !stripe_stages.iter().any(|st| st.local_col == lc))
                    .filter_map(|&lc| sv.column(needed[lc]).ok()?.paged_meta().ok())
                    .map(|p| p.storage_bytes())
                    .fold(0u64, u64::saturating_add);
                let large_payload =
                    payload_bytes > self.scan_options.coalesce.max_coalesced_bytes as u64;
                let defer_payload = !stripe_stages.is_empty()
                    && (expected_surviving < 1.0
                        || (selectivity < SELECTIVE_PAYLOAD_DEFERRAL && large_payload));
                let mut plan_cols: Vec<(usize, u64, usize)> = Vec::new();
                let mut deferred_cols: Vec<(usize, u64, usize)> = Vec::new();
                let push_col = |local_i: usize, dst: &mut Vec<(usize, u64, usize)>| {
                    let orig_col = needed[local_i];
                    if dst.iter().any(|&(c, ..)| c == orig_col) {
                        return;
                    }
                    if let Ok(p) = sv.column(orig_col).and_then(|c| c.paged_meta())
                        && !is_valid_only_local[local_i]
                        && !(offsets_only_local[local_i] && p.offsets.is_some())
                        && let Some(contiguous_len) = check_coalesce_whole_col(&p)
                            .filter(|&len| len <= max_col_prefetch_bytes)
                    {
                        dst.push((orig_col, p.data_offset, contiguous_len));
                    }
                };
                if !defer_payload {
                    for &lc in &active_local_cols {
                        push_col(lc, &mut plan_cols);
                    }
                } else {
                    let mut running = s.num_rows as f64;
                    let mut eager_cut = 0usize;
                    for (idx, st) in stripe_stages.iter().enumerate() {
                        push_col(st.local_col, &mut plan_cols);
                        running *= st.est_selectivity;
                        eager_cut = idx + 1;
                        if running < 1.0 {
                            break;
                        }
                    }
                    for st in &stripe_stages[eager_cut..] {
                        if !plan_cols.iter().any(|&(c, ..)| c == st.orig_col) {
                            push_col(st.local_col, &mut deferred_cols);
                        }
                    }
                    for &lc in &projection {
                        let orig = needed[lc];
                        if !plan_cols.iter().any(|&(c, ..)| c == orig) {
                            push_col(lc, &mut deferred_cols);
                        }
                    }
                }
                if plan_cols.is_empty() && deferred_cols.is_empty() {
                    None
                } else {
                    let stage_static_sels = stripe_stages
                        .iter()
                        .map(|st| (st.orig_col, st.est_selectivity))
                        .collect();
                    let id = prefetch_plans.len();
                    prefetch_plans.push(RgPrefetchPlan {
                        file_key: opened.location.clone(),
                        file_len: opened.data_end,
                        cols: plan_cols,
                        morsel_count,
                        deferred_cols,
                        sparse_deferred_cols: Vec::new(),
                        dict_first_cols: Vec::new(),
                        stage_static_sels,
                        rg_rows: s.num_rows,
                        filter_feedback: filter_feedback.clone(),
                    });
                    Some(id)
                }
            } else {
                None
            };

            let narrow_init = vec![false; needed.len()];
            if let (Some(stride), Some(p_cnt)) = (split_stride, s.split_pages)
                && p_cnt > stride
            {
                let shared_meta = Arc::new(SharedStripeMeta {
                    cols: parking_lot::Mutex::new(vec![None; needed.len()]),
                    remaining_morsels: std::sync::atomic::AtomicUsize::new(morsel_count),
                });
                let mut p_start = 0usize;
                while p_start < p_cnt {
                    let p_end = (p_start + stride).min(p_cnt);
                    let frac_pages = p_end - p_start;
                    let sub_rows =
                        ((s.num_rows as u128 * frac_pages as u128) / p_cnt as u128).max(1) as usize;
                    let sub_bytes = crate::table_source::ParquetMorsel::projected_range_bytes(
                        s.est_bytes,
                        p_cnt,
                        p_start,
                        frac_pages,
                    );
                    morsel_slot_ids.push(slot_id);
                    morsels.push(GooseMorsel {
                        source_ctx: Arc::clone(source_ctx),
                        location: opened.location.clone(),
                        file: Arc::clone(&opened.file),
                        stripe_idx: s.local_idx,
                        stripe_id: s.stripe_id,
                        stripe_row_offset: s.stripe_row_offset,
                        delete_positions: None,
                        num_rows: s.num_rows,
                        estimated_rows: sub_rows,
                        page_range: Some((p_start, p_end)),
                        lease: GooseMorselLease::new(Some(Arc::clone(&shared_meta)), None),
                        estimated_bytes: sub_bytes,
                        needed_cols: needed.clone(),
                        schema: schema.clone(),
                        stages: stripe_stages.clone(),
                        filter_feedback: filter_feedback.clone(),
                        projection: projection.clone(),
                        output_projections: output_projections.clone(),
                        output_schema: output_schema.clone(),
                        narrow_decimal_cols: narrow_init.clone(),
                        pushed_agg: None,
                    });
                    p_start = p_end;
                }
                continue;
            }
            morsel_slot_ids.push(slot_id);
            morsels.push(GooseMorsel {
                source_ctx: Arc::clone(source_ctx),
                location: opened.location.clone(),
                file: Arc::clone(&opened.file),
                stripe_idx: s.local_idx,
                stripe_id: s.stripe_id,
                stripe_row_offset: s.stripe_row_offset,
                delete_positions: None,
                num_rows: s.num_rows,
                estimated_rows: s.num_rows,
                page_range: None,
                lease: GooseMorselLease::new(None, None),
                estimated_bytes: s.est_bytes,
                needed_cols: needed.clone(),
                schema: schema.clone(),
                stages: stripe_stages,
                filter_feedback: filter_feedback.clone(),
                projection: projection.clone(),
                output_projections: output_projections.clone(),
                output_schema: output_schema.clone(),
                narrow_decimal_cols: narrow_init,
                pushed_agg: None,
            });
        }

        stats.total_row_groups = stats.total_files;
        stats.pruned_row_groups = stats.pruned_files;
        let morsels = morsels
            .into_iter()
            .map(IoMorsel::custom)
            .zip(morsel_slot_ids)
            .collect();
        Ok((morsels, stats))
    }
}
