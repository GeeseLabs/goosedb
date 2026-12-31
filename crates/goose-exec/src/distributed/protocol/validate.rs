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

//! Structural validation of decoded distributed RPC wire messages.

use goose_ir::error::MAX_ERROR_CAUSE_FRAMES;

use crate::distributed::DistributedError;
use crate::distributed::partition_store::MAX_SHUFFLE_PARTITIONS;
use crate::distributed::protocol::exchange::BucketStat;
use crate::distributed::protocol::exchange::IncomingExchangeSpec;
use crate::distributed::protocol::exchange::OutgoingExchange;
use crate::distributed::protocol::exchange::StageSplitPolicy;
use crate::distributed::protocol::key_range::KeyRange;
use crate::distributed::protocol::key_range_codec::MAX_TYPED_BOUND_BYTES;
use crate::distributed::protocol::plan_codec::validate_partitioning;
use crate::distributed::protocol::plan_codec::validate_physical_plan;
use crate::distributed::protocol::plan_codec::validate_profile_node;
use crate::distributed::protocol::plan_codec::validate_schema;
use crate::distributed::protocol::wire::WireMessage;
use crate::metrics::shuffle::HASH_SAMPLE;
use crate::metrics::shuffle::MAX_PEERS;

fn validate_tenant(tenant: &mut goose_ir::TenantTag) -> exn::Result<(), DistributedError> {
    *tenant = goose_ir::TenantTag::new(tenant.id(), tenant.weight())
        .map_err(|e| DistributedError::data_corruption(e.to_string()))?;
    Ok(())
}

fn validate_incoming_exchanges(
    specs: &[IncomingExchangeSpec],
) -> exn::Result<(), DistributedError> {
    for spec in specs {
        if spec.skew_slices.iter().any(|s| s.chunk_stride == 0) {
            exn::bail!(DistributedError::data_corruption(
                "Invalid zero skew slice stride"
            ));
        }
    }
    Ok(())
}

fn validate_outgoing_exchange(out: &OutgoingExchange) -> exn::Result<(), DistributedError> {
    if out.filter_keys.len() > KeyRange::MAX_FILTER_KEYS
        || out.composite_filter_keys.len() > KeyRange::MAX_FILTER_KEYS
    {
        exn::bail!(DistributedError::data_corruption(
            "Too many exchange filter keys"
        ));
    }
    let mut total_words = 0usize;
    for (idx, &(slot, words)) in out.filter_keys.iter().enumerate() {
        if out.filter_keys[..idx].iter().any(|&(seen, _)| seen == slot) {
            exn::bail!(DistributedError::data_corruption(
                "Duplicate exchange filter key"
            ));
        }
        if words != 0 && (!words.is_power_of_two() || words as usize > KeyRange::MAX_WORDS) {
            exn::bail!(DistributedError::data_corruption(
                "Invalid exchange filter capacity"
            ));
        }
        total_words = total_words.saturating_add(words as usize);
        if total_words > KeyRange::MAX_WORDS {
            exn::bail!(DistributedError::data_corruption(
                "Excessive exchange filter capacity"
            ));
        }
    }
    for (idx, (slots, words)) in out.composite_filter_keys.iter().enumerate() {
        if slots.len() < 2
            || slots.len() > KeyRange::MAX_COMPOSITE_KEY_COLS
            || out.composite_filter_keys[..idx]
                .iter()
                .any(|(seen, _)| seen == slots)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid composite exchange filter key"
            ));
        }
        if *words != 0 && (!words.is_power_of_two() || *words as usize > KeyRange::MAX_WORDS) {
            exn::bail!(DistributedError::data_corruption(
                "Invalid composite exchange filter capacity"
            ));
        }
        total_words = total_words.saturating_add(*words as usize);
        if total_words > KeyRange::MAX_WORDS {
            exn::bail!(DistributedError::data_corruption(
                "Excessive exchange filter capacity"
            ));
        }
    }
    validate_partitioning(&out.partitioning)?;
    for sort in out
        .sort_sample_exprs
        .iter()
        .chain(out.range_partition.iter().flat_map(|p| &p.exprs))
    {
        super::plan_codec::validate_builtin_expr(&sort.expr, 0)?;
    }
    let n = out.target_addrs.len();
    if let Some(local_idx) = out.local_target_idx
        && local_idx >= n
    {
        exn::bail!(DistributedError::data_corruption(
            "Invalid local exchange destination"
        ));
    }
    if out.num_buckets == 0 || out.bucket_owners.len() != usize::from(out.num_buckets) {
        exn::bail!(DistributedError::data_corruption(
            "Invalid outgoing virtual bucket owner table length"
        ));
    }
    if n > 0
        && out
            .bucket_owners
            .iter()
            .any(|&owner| usize::from(owner) >= n)
    {
        exn::bail!(DistributedError::data_corruption(
            "Virtual bucket owner index out of target bounds"
        ));
    }
    if out.sort_sample_exprs.len() > crate::distributed::range_sort::MAX_SORT_SAMPLE_COLS {
        exn::bail!(DistributedError::data_corruption(
            "Too many sort sample expressions"
        ));
    }
    if let Some(rp) = &out.range_partition
        && (rp.exprs.is_empty()
            || rp.exprs.len() > crate::distributed::range_sort::MAX_SORT_SAMPLE_COLS
            || rp.num_partitions == 0
            || rp.num_partitions != out.num_buckets
            || rp.splitters.len() > crate::distributed::range_sort::MAX_RANGE_SPLITTERS
            || rp.splitters.iter().any(|s| s.len() != rp.exprs.len()))
    {
        exn::bail!(DistributedError::data_corruption(
            "Invalid range partition specification"
        ));
    }
    Ok(())
}

fn validate_bucket_stats(stats: &[BucketStat]) -> exn::Result<(), DistributedError> {
    // Each producer summarizes its stage once across all virtual buckets.
    let mut have_summary = false;
    let mut have_composite = false;
    for stat in stats {
        if stat.has_null_key && stat.rows == 0 {
            exn::bail!(DistributedError::data_corruption(
                "Invalid bucket stats: empty bucket cannot contain NULL key"
            ));
        }
        if stat.key_ranges.len() > KeyRange::MAX_FILTER_KEYS
            || (!stat.key_ranges.is_empty() && have_summary)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid integer membership range"
            ));
        }
        if !stat.key_ranges.is_empty() {
            have_summary = true;
        }
        if stat.composite_key_blooms.len() > KeyRange::MAX_FILTER_KEYS
            || (!stat.composite_key_blooms.is_empty() && have_composite)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid composite membership range"
            ));
        }
        if !stat.composite_key_blooms.is_empty() {
            have_composite = true;
        }
        if stat.sort_samples.len() > crate::distributed::range_sort::MAX_SORT_SAMPLES_PER_WORKER
            || stat
                .sort_samples
                .iter()
                .any(|s| s.len() > crate::distributed::range_sort::MAX_SORT_SAMPLE_COLS)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid sort sample payload"
            ));
        }
        let mut total_capacity = 0usize;
        for (idx, (slot, range)) in stat.key_ranges.iter().enumerate() {
            if stat.key_ranges[..idx].iter().any(|(seen, _)| seen == slot) {
                exn::bail!(DistributedError::data_corruption(
                    "Duplicate integer membership key"
                ));
            }
            if range.mask != 0 {
                total_capacity = total_capacity.saturating_add(range.words.len());
                if total_capacity > KeyRange::MAX_WORDS {
                    exn::bail!(DistributedError::data_corruption(
                        "Excessive integer membership range"
                    ));
                }
            }
        }
        for (idx, (slots, range)) in stat.composite_key_blooms.iter().enumerate() {
            if slots.len() < 2
                || slots.len() > KeyRange::MAX_COMPOSITE_KEY_COLS
                || stat.composite_key_blooms[..idx]
                    .iter()
                    .any(|(seen, _)| seen == slots)
            {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid composite membership key"
                ));
            }
            if range.mask != 0 {
                total_capacity = total_capacity.saturating_add(range.words.len());
                if total_capacity > KeyRange::MAX_WORDS {
                    exn::bail!(DistributedError::data_corruption(
                        "Excessive composite membership range"
                    ));
                }
            }
        }
    }
    Ok(())
}

fn validate_split_policy(policy: &StageSplitPolicy) -> exn::Result<(), DistributedError> {
    if let Some(lease) = &policy.work_lease
        && (lease.server_addr.is_empty()
            || lease.total_units == 0
            || lease.initial_units.iter().any(|&u| u >= lease.total_units))
    {
        exn::bail!(DistributedError::data_corruption(
            "Invalid work lease specification"
        ));
    }
    if policy.extended_scan_blooms.len() > KeyRange::MAX_FILTER_KEYS * 2 {
        exn::bail!(DistributedError::data_corruption(
            "Too many extended scan bloom filters"
        ));
    }
    let mut total_words = 0usize;
    for bloom in &policy.extended_scan_blooms {
        if bloom.col_slots.is_empty() || bloom.col_slots.len() > KeyRange::MAX_COMPOSITE_KEY_COLS {
            exn::bail!(DistributedError::data_corruption(
                "Invalid extended scan bloom column slots"
            ));
        }
        if let Some((lo, hi)) = &bloom.utf8_bounds
            && (bloom.col_slots.len() != 1
                || lo.len() > MAX_TYPED_BOUND_BYTES
                || hi.len() > MAX_TYPED_BOUND_BYTES
                || lo > hi)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid extended scan UTF-8 bounds"
            ));
        }
        if !bloom.words.is_empty() && !bloom.words.len().is_power_of_two() {
            exn::bail!(DistributedError::data_corruption(
                "Invalid extended scan bloom word count"
            ));
        }
        total_words = total_words.saturating_add(bloom.words.len());
        if total_words > KeyRange::MAX_WORDS {
            exn::bail!(DistributedError::data_corruption(
                "Excessive extended scan bloom memory"
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_wire_message(msg: &mut WireMessage) -> exn::Result<(), DistributedError> {
    match msg {
        WireMessage::OpenJob { required_udfs, .. } => {
            if required_udfs.iter().any(|id| !id.valid()) {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid required scalar name"
                ));
            }
        }
        WireMessage::RunCompactionTaskV2 { tenant, .. } => validate_tenant(tenant)?,
        WireMessage::ShuffleProfile { edges, .. } => {
            if edges.edges.len() > MAX_PEERS {
                exn::bail!(DistributedError::data_corruption("Too many shuffle edges"));
            }
            let omitted_count = edges.omitted_edges.smallest.len();
            if omitted_count > HASH_SAMPLE
                || (edges.omitted_edges.approximate && omitted_count != HASH_SAMPLE)
            {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid omitted-edge sample"
                ));
            }
        }
        WireMessage::RunStage {
            stream_results,
            plan,
            stage_scans,
            outgoing,
            incoming_exchanges,
            split_policy,
            tenant,
            ..
        } => {
            if *stream_results && outgoing.is_some() {
                exn::bail!(DistributedError::data_corruption(
                    "An exchange producer cannot also stream root results"
                ));
            }
            validate_physical_plan(plan, 0)?;
            for scan in stage_scans {
                validate_schema(&scan.schema)?;
            }
            if let Some(out) = outgoing {
                validate_outgoing_exchange(out)?;
            }
            validate_incoming_exchanges(incoming_exchanges)?;
            if let Some(policy) = split_policy {
                validate_split_policy(policy)?;
            }
            validate_tenant(tenant)?;
        }
        WireMessage::RunSinkStage {
            plan,
            stage_scans,
            incoming_exchanges,
            split_policy,
            tenant,
            ..
        } => {
            validate_physical_plan(plan, 0)?;
            for scan in stage_scans {
                validate_schema(&scan.schema)?;
            }
            validate_incoming_exchanges(incoming_exchanges)?;
            if let Some(policy) = split_policy {
                validate_split_policy(policy)?;
            }
            validate_tenant(tenant)?;
        }
        WireMessage::PreparePipelineStage { tenant, .. } => {
            validate_tenant(tenant)?;
        }
        WireMessage::StageResult {
            profile,
            bucket_stats,
            partition_table,
            ..
        } => {
            validate_profile_node(profile, 0)?;
            validate_bucket_stats(bucket_stats)?;
            if let Some(table) = partition_table
                && table.partition_bytes.len() > MAX_SHUFFLE_PARTITIONS
            {
                exn::bail!(DistributedError::data_corruption(
                    "Compact partition byte table exceeds partition limit"
                ));
            }
        }
        WireMessage::SinkStageResult { profile, .. } => {
            validate_profile_node(profile, 0)?;
        }
        WireMessage::Error {
            code,
            message,
            report: Some(report),
        } => {
            if report.causes.len() > MAX_ERROR_CAUSE_FRAMES {
                exn::bail!(DistributedError::data_corruption(format!(
                    "Wire ErrorReport cause count {} exceeds limit {MAX_ERROR_CAUSE_FRAMES}",
                    report.causes.len()
                )));
            }
            report.code = *code;
            report.category = code.category();
            report.retryable = code.is_retryable();
            report.message = message.clone();
            report.enforce_bounds();
        }
        WireMessage::WorkerSlots { snapshot, .. } => {
            if snapshot.events.len() > crate::distributed::slots::EVENT_HISTORY {
                exn::bail!(DistributedError::data_corruption(
                    "Worker slot history exceeds the event limit"
                ));
            }
        }
        WireMessage::FetchShuffleBatch { reqs, .. } => {
            if reqs.len() > WireMessage::MAX_FETCH_BATCH_REQS {
                exn::bail!(DistributedError::data_corruption(
                    "Fetch shuffle batch request count exceeds limit"
                ));
            }
        }
        WireMessage::ResultCredit | WireMessage::StopResultStream => {
            exn::bail!(DistributedError::data_corruption(
                "Root stream control signal must use 1-byte raw framing"
            ));
        }
        _ => {}
    }
    Ok(())
}
