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

//! Non-TPC blind-spot benchmark suite: deterministic Zipf skew (`s = 0.8 / 1.2 / 1.5 / 2.0`
//! vs uniform control), NULL-heavy keys, non-TPC query patterns (ASOF join, range join,
//! UNNEST, CUBE, multi-COUNT(DISTINCT), ordered-set aggregates, QUALIFY, sliding window frames,
//! large IN lists, correlated scalar subqueries, set operations, PIVOT), and under-tested
//! scalar functions (regex, string, temporal, JSON/Variant, math, casts, arrays).

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPathSet;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_utils::fixtures::SplitMixRng;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde::Deserialize;
use serde::Serialize;

use super::WorkloadDef;
use crate::BenchError;

const BLINDSPOT_MANIFEST_VERSION: u32 = 1;
/// Base UTC timestamp: `2025-01-01 00:00:00` in microseconds since Unix epoch.
const BASE_TS_MICROS: i64 = 1_735_689_600_000_000;
const MICROS_PER_SEC: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SEC;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BlindspotManifest {
    version: u32,
    seed: u64,
    rows: usize,
    row_group_size: usize,
    total_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct BlindspotDataset {
    pub skew_events_parquet: PathBuf,
    pub skew_dim_parquet: PathBuf,
    pub skew_dim_dup_parquet: PathBuf,
    pub quotes_parquet: PathBuf,
    pub trades_parquet: PathBuf,
    pub range_windows_parquet: PathBuf,
    pub total_bytes: u64,
    pub cache_reused: bool,
}

/// Deterministic inverse-CDF sampler for Zipf(`domain`, `s`) returning keys in `1..=domain`.
struct ZipfSampler {
    cdf: Vec<f64>,
}

impl ZipfSampler {
    fn new(domain: usize, exponent: f64) -> Self {
        let domain = domain.max(1);
        let mut cdf = Vec::with_capacity(domain);
        let mut sum = 0.0f64;
        for rank in 1..=domain {
            sum += 1.0 / (rank as f64).powf(exponent);
            cdf.push(sum);
        }
        let inv_total = 1.0 / sum;
        for v in &mut cdf {
            *v *= inv_total;
        }
        if let Some(last) = cdf.last_mut() {
            *last = 1.0;
        }
        Self { cdf }
    }

    fn sample(&self, rng: &mut SplitMixRng) -> i64 {
        // Uniform f64 in [0, 1) using 53 bits of deterministic entropy.
        let u = ((rng.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64));
        let idx = self.cdf.partition_point(|&c| c < u);
        (idx.min(self.cdf.len() - 1) as i64) + 1
    }
}

fn format_ts_ymd_hms(day_offset: i64, sec_in_day: i64) -> String {
    // Simple deterministic calendar within 2025 (non-leap year): 90-day window Jan..Mar.
    let d = day_offset.rem_euclid(90);
    let (month, day) = if d < 31 {
        (1, d + 1)
    } else if d < 59 {
        (2, d - 31 + 1)
    } else {
        (3, d - 59 + 1)
    };
    let hh = sec_in_day / 3600;
    let mm = (sec_in_day % 3600) / 60;
    let ss = sec_in_day % 60;
    format!("2025-{month:02}-{day:02} {hh:02}:{mm:02}:{ss:02}")
}

/// Generates or loads the deterministic non-TPC blind-spot Parquet dataset in `dir`.
pub fn generate_or_load_blindspot_dataset(
    dir: &Path,
    seed: u64,
    rows: usize,
    row_group_size: usize,
) -> exn::Result<BlindspotDataset, BenchError> {
    let sub = dir.join("blindspot");
    std::fs::create_dir_all(&sub)
        .map_err(|e| BenchError::internal(format!("Failed to create {}: {e}", sub.display())))?;

    let skew_events_parquet = sub.join("skew_events.parquet");
    let skew_dim_parquet = sub.join("skew_dim.parquet");
    let skew_dim_dup_parquet = sub.join("skew_dim_dup.parquet");
    let quotes_parquet = sub.join("quotes.parquet");
    let trades_parquet = sub.join("trades.parquet");
    let range_windows_parquet = sub.join("range_windows.parquet");
    let manifest_path = sub.join("blindspot_manifest.json");

    if manifest_path.exists()
        && skew_events_parquet.exists()
        && skew_dim_parquet.exists()
        && skew_dim_dup_parquet.exists()
        && quotes_parquet.exists()
        && trades_parquet.exists()
        && range_windows_parquet.exists()
        && let Ok(raw) = std::fs::read_to_string(&manifest_path)
        && let Ok(m) = serde_json::from_str::<BlindspotManifest>(&raw)
        && m.version == BLINDSPOT_MANIFEST_VERSION
        && m.seed == seed
        && m.rows == rows
        && m.row_group_size == row_group_size
    {
        return Ok(BlindspotDataset {
            skew_events_parquet,
            skew_dim_parquet,
            skew_dim_dup_parquet,
            quotes_parquet,
            trades_parquet,
            range_windows_parquet,
            total_bytes: m.total_bytes,
            cache_reused: true,
        });
    }

    let mut rng = SplitMixRng::from_raw_seed(seed ^ 0xB11D_5907_u64);
    let key_domain = (rows / 10).clamp(500, 50_000);
    let zipf_08 = ZipfSampler::new(key_domain, 0.8);
    let zipf_12 = ZipfSampler::new(key_domain, 1.2);
    let zipf_15 = ZipfSampler::new(key_domain, 1.5);
    let zipf_20 = ZipfSampler::new(key_domain, 2.0);
    let symbol_domain = (rows / 250).clamp(64, 2_000);
    let zipf_sym = ZipfSampler::new(symbol_domain, 1.2);

    // 1. skew_dim (unique 1..=key_domain)
    let dim_schema = Schema::new(vec![
        Field::new("dim_k", DataType::Int64, false),
        Field::new("dim_group", DataType::Utf8, false),
        Field::new("dim_weight", DataType::Float64, false),
    ]);
    let groups = ["G0", "G1", "G2", "G3", "G4", "G5", "G6", "G7"];
    let mut d_k = Vec::with_capacity(key_domain);
    let mut d_g = Vec::with_capacity(key_domain);
    let mut d_w = Vec::with_capacity(key_domain);
    for idx in 0..key_domain {
        let r = rng.next_u64();
        d_k.push(ScalarValue::Int64((idx as i64) + 1));
        d_g.push(ScalarValue::Utf8(
            groups[((r >> 3) as usize) % groups.len()].into(),
        ));
        d_w.push(ScalarValue::Float64(((r % 4000) as f64) * 0.05));
    }
    let dim_batch = RowVector::new_with_rows(
        Arc::new(dim_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &d_k).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &d_g).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Float64, &d_w).map_err(BenchError::from_vector)?,
        ],
        key_domain,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(&skew_dim_parquet, &dim_schema, &[dim_batch], row_group_size)
        .map_err(BenchError::from_io)?;

    // 2. skew_dim_dup (Zipf-duplicated dimension for M:N hot-key joins & set-ops)
    let dup_rows = (rows / 50).clamp(500, 10_000);
    let dup_schema = Schema::new(vec![
        Field::new("dim_k", DataType::Int64, false),
        Field::new("dup_tag", DataType::Utf8, false),
        Field::new("dup_val", DataType::Float64, false),
    ]);
    let dup_zipf = ZipfSampler::new(key_domain.min(5_000), 1.0);
    let mut dd_k = Vec::with_capacity(dup_rows);
    let mut dd_t = Vec::with_capacity(dup_rows);
    let mut dd_v = Vec::with_capacity(dup_rows);
    for idx in 0..dup_rows {
        let r = rng.next_u64();
        // Keep hot-key multiplicity bounded (keys 1..=20 get capped multiplicity so M:N stays fast)
        let k = if idx < dup_rows / 5 {
            ((idx % 200) as i64) + 1
        } else {
            dup_zipf.sample(&mut rng)
        };
        dd_k.push(ScalarValue::Int64(k));
        dd_t.push(ScalarValue::Utf8(format!("dup_{}", r % 64)));
        dd_v.push(ScalarValue::Float64(((r % 2000) as f64) * 0.1));
    }
    let dup_batch = RowVector::new_with_rows(
        Arc::new(dup_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &dd_k).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &dd_t).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Float64, &dd_v).map_err(BenchError::from_vector)?,
        ],
        dup_rows,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(
        &skew_dim_dup_parquet,
        &dup_schema,
        &[dup_batch],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    // 3. quotes & trades (Zipf symbol distribution for ASOF joins)
    let quote_rows = (rows / 5).clamp(1_000, 120_000);
    let trade_rows = (rows / 5).clamp(1_000, 120_000);
    let quotes_schema = Schema::new(vec![
        Field::new("symbol_id", DataType::Int64, false),
        Field::new("quote_ts", DataType::TimestampMicros, false),
        Field::new("bid", DataType::Float64, false),
    ]);
    let trades_schema = Schema::new(vec![
        Field::new("symbol_id", DataType::Int64, false),
        Field::new("trade_ts", DataType::TimestampMicros, false),
        Field::new("qty", DataType::Int64, false),
    ]);
    let mut q_sym = Vec::with_capacity(quote_rows);
    let mut q_ts = Vec::with_capacity(quote_rows);
    let mut q_bid = Vec::with_capacity(quote_rows);
    for _ in 0..quote_rows {
        let sym = zipf_sym.sample(&mut rng);
        let r = rng.next_u64();
        let off = ((r % (90 * 86_400)) as i64) * MICROS_PER_SEC + ((r >> 32) % 1_000_000) as i64;
        q_sym.push(ScalarValue::Int64(sym));
        q_ts.push(ScalarValue::TimestampMicros(BASE_TS_MICROS + off));
        q_bid.push(ScalarValue::Float64(10.0 + ((r % 50000) as f64) * 0.01));
    }
    let quotes_batch = RowVector::new_with_rows(
        Arc::new(quotes_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &q_sym).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::TimestampMicros, &q_ts)
                .map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Float64, &q_bid).map_err(BenchError::from_vector)?,
        ],
        quote_rows,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(
        &quotes_parquet,
        &quotes_schema,
        &[quotes_batch],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    let mut t_sym = Vec::with_capacity(trade_rows);
    let mut t_ts = Vec::with_capacity(trade_rows);
    let mut t_qty = Vec::with_capacity(trade_rows);
    for _ in 0..trade_rows {
        let sym = zipf_sym.sample(&mut rng);
        let r = rng.next_u64();
        let off = ((r % (90 * 86_400)) as i64) * MICROS_PER_SEC + ((r >> 32) % 1_000_000) as i64;
        t_sym.push(ScalarValue::Int64(sym));
        t_ts.push(ScalarValue::TimestampMicros(BASE_TS_MICROS + off));
        t_qty.push(ScalarValue::Int64(((r % 100) as i64) + 1));
    }
    let trades_batch = RowVector::new_with_rows(
        Arc::new(trades_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &t_sym).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::TimestampMicros, &t_ts)
                .map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Int64, &t_qty).map_err(BenchError::from_vector)?,
        ],
        trade_rows,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(
        &trades_parquet,
        &trades_schema,
        &[trades_batch],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    // 4. range_windows (2,000 intervals across 20 buckets for BETWEEN range joins)
    let win_rows = 2_000usize;
    let win_schema = Schema::new(vec![
        Field::new("bucket_id", DataType::Int64, false),
        Field::new("start_ts", DataType::TimestampMicros, false),
        Field::new("end_ts", DataType::TimestampMicros, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    let mut w_b = Vec::with_capacity(win_rows);
    let mut w_s = Vec::with_capacity(win_rows);
    let mut w_e = Vec::with_capacity(win_rows);
    let mut w_l = Vec::with_capacity(win_rows);
    for idx in 0..win_rows {
        let bucket = (idx % 20) as i64;
        let slot = (idx / 20) as i64; // 100 slots per bucket across 90 days
        let start = BASE_TS_MICROS + slot * (90 * MICROS_PER_DAY / 100);
        let end = start + (MICROS_PER_DAY / 2); // 12-hour window
        w_b.push(ScalarValue::Int64(bucket));
        w_s.push(ScalarValue::TimestampMicros(start));
        w_e.push(ScalarValue::TimestampMicros(end));
        w_l.push(ScalarValue::Utf8(format!("win_{bucket}_{slot}")));
    }
    let win_batch = RowVector::new_with_rows(
        Arc::new(win_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &w_b).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::TimestampMicros, &w_s)
                .map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::TimestampMicros, &w_e)
                .map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &w_l).map_err(BenchError::from_vector)?,
        ],
        win_rows,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(
        &range_windows_parquet,
        &win_schema,
        &[win_batch],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    // 5. skew_events (main N-row table with uniform + Zipf 0.8/1.2/1.5/2.0 + NULL-heavy +
    //    text/JSON/ts)
    let events_schema = Schema::new(vec![
        Field::new("row_id", DataType::Int64, false),
        Field::new("uniform_k", DataType::Int64, false),
        Field::new("zipf_08_k", DataType::Int64, false),
        Field::new("zipf_12_k", DataType::Int64, false),
        Field::new("zipf_15_k", DataType::Int64, false),
        Field::new("zipf_20_k", DataType::Int64, false),
        Field::new("null_heavy_k", DataType::Int64, true),
        Field::new("zipf_str", DataType::Utf8, false),
        Field::new("event_ts", DataType::TimestampMicros, false),
        Field::new("ts_text", DataType::Utf8, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("score", DataType::Int64, true),
        Field::new("tags_csv", DataType::Utf8, false),
        Field::new("json_text", DataType::Utf8, false),
    ]);

    let str_pool: Vec<String> = (0..key_domain.min(4_096))
        .map(|i| {
            let prefix = match i % 4 {
                0 => "  User_Alpha",
                1 => "  Acct_Beta",
                2 => "  Org_Gamma",
                _ => "  Svc_Delta",
            };
            let suffix = match i % 3 {
                0 => "Example.COM  ",
                1 => "Corp.IO  ",
                _ => "Labs.DEV  ",
            };
            format!("{prefix}_{i:05}@{suffix}")
        })
        .collect();
    let json_pool: Vec<String> = (0..256usize)
        .map(|i| {
            format!(
                r#"{{"user":{{"id":{},"tier":"t{}","active":{}}},"region":"r{}","tags":["k{}","m{}"]}}"#,
                i + 1,
                i % 5,
                if i % 2 == 0 { "true" } else { "false" },
                i % 8,
                i % 16,
                i % 7,
            )
        })
        .collect();
    let tags_pool: Vec<String> = (0..128usize)
        .map(|i| format!("tag_{},cat_{},seg_{},grp_{}", i % 12, i % 7, i % 5, i % 16))
        .collect();

    let mut batches = Vec::new();
    let mut remaining = rows;
    let mut row_id = 0i64;
    while remaining > 0 {
        let take = remaining.min(row_group_size);
        let mut c_rid = Vec::with_capacity(take);
        let mut c_uni = Vec::with_capacity(take);
        let mut c_z08 = Vec::with_capacity(take);
        let mut c_z12 = Vec::with_capacity(take);
        let mut c_z15 = Vec::with_capacity(take);
        let mut c_z20 = Vec::with_capacity(take);
        let mut c_nul = Vec::with_capacity(take);
        let mut c_str = Vec::with_capacity(take);
        let mut c_ts = Vec::with_capacity(take);
        let mut c_tst = Vec::with_capacity(take);
        let mut c_amt = Vec::with_capacity(take);
        let mut c_scr = Vec::with_capacity(take);
        let mut c_tag = Vec::with_capacity(take);
        let mut c_jsn = Vec::with_capacity(take);

        for _ in 0..take {
            row_id += 1;
            let r1 = rng.next_u64();
            let r2 = rng.next_u64();
            let uni = ((r1 % (key_domain as u64)) as i64) + 1;
            let z08 = zipf_08.sample(&mut rng);
            let z12 = zipf_12.sample(&mut rng);
            let z15 = zipf_15.sample(&mut rng);
            let z20 = zipf_20.sample(&mut rng);
            let nul = if (r1 & 1) == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(z12)
            };
            let s_idx = ((z12 - 1) as usize) % str_pool.len();
            let day_off = ((r2 >> 8) % 90) as i64;
            let sec_in_day = ((r2 >> 24) % 86_400) as i64;
            let ts = BASE_TS_MICROS + day_off * MICROS_PER_DAY + sec_in_day * MICROS_PER_SEC;
            let amt = (((r2 % 40_000) as f64) - 5_000.0) * 0.01;
            let scr = if (r1 >> 4).is_multiple_of(5) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((r2 >> 40) % 100) as i64)
            };

            c_rid.push(ScalarValue::Int64(row_id));
            c_uni.push(ScalarValue::Int64(uni));
            c_z08.push(ScalarValue::Int64(z08));
            c_z12.push(ScalarValue::Int64(z12));
            c_z15.push(ScalarValue::Int64(z15));
            c_z20.push(ScalarValue::Int64(z20));
            c_nul.push(nul);
            c_str.push(ScalarValue::Utf8(str_pool[s_idx].clone()));
            c_ts.push(ScalarValue::TimestampMicros(ts));
            c_tst.push(ScalarValue::Utf8(format_ts_ymd_hms(day_off, sec_in_day)));
            c_amt.push(ScalarValue::Float64(amt));
            c_scr.push(scr);
            c_tag.push(ScalarValue::Utf8(
                tags_pool[(r1 as usize) % tags_pool.len()].clone(),
            ));
            c_jsn.push(ScalarValue::Utf8(
                json_pool[((r2 >> 12) as usize) % json_pool.len()].clone(),
            ));
        }

        let batch = RowVector::new_with_rows(
            Arc::new(events_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &c_rid).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &c_uni).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &c_z08).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &c_z12).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &c_z15).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &c_z20).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &c_nul).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &c_str).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::TimestampMicros, &c_ts)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &c_tst).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Float64, &c_amt)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &c_scr).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &c_tag).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &c_jsn).map_err(BenchError::from_vector)?,
            ],
            take,
        )
        .map_err(BenchError::from_vector)?;
        batches.push(batch);
        remaining -= take;
    }

    write_parquet_file(
        &skew_events_parquet,
        &events_schema,
        &batches,
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    let mut total_bytes = 0u64;
    for p in [
        &skew_events_parquet,
        &skew_dim_parquet,
        &skew_dim_dup_parquet,
        &quotes_parquet,
        &trades_parquet,
        &range_windows_parquet,
    ] {
        total_bytes = total_bytes.saturating_add(
            std::fs::metadata(p)
                .map_err(|e| BenchError::internal(format!("Metadata error {}: {e}", p.display())))?
                .len(),
        );
    }

    let manifest = BlindspotManifest {
        version: BLINDSPOT_MANIFEST_VERSION,
        seed,
        rows,
        row_group_size,
        total_bytes,
    };
    let manifest_json = serde_json::to_string_pretty(&manifest)
        .map_err(|e| BenchError::internal(format!("Manifest encode error: {e}")))?;
    std::fs::write(&manifest_path, manifest_json).map_err(|e| {
        BenchError::internal(format!("Failed to write {}: {e}", manifest_path.display()))
    })?;

    Ok(BlindspotDataset {
        skew_events_parquet,
        skew_dim_parquet,
        skew_dim_dup_parquet,
        quotes_parquet,
        trades_parquet,
        range_windows_parquet,
        total_bytes,
        cache_reused: false,
    })
}

pub fn build_blindspot_context(
    dataset: &BlindspotDataset,
    threads: usize,
    spill_dir: Option<&Path>,
    disabled_fast_paths: FastPathSet,
) -> exn::Result<SessionContext, BenchError> {
    let cfg = ExecutionConfig::default()
        .with_disabled_fast_paths(disabled_fast_paths)
        .with_num_drivers(threads.max(1))
        .with_morsel_size(32_768)
        .with_batch_size(4_096);
    let mut ctx = SessionContext::with_config(cfg);
    if let Some(sd) = spill_dir {
        ctx = ctx.with_spill_dir(sd);
    }
    ctx.register_parquet("skew_events", vec![dataset.skew_events_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("skew_dim", vec![dataset.skew_dim_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("skew_dim_dup", vec![dataset.skew_dim_dup_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("quotes", vec![dataset.quotes_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("trades", vec![dataset.trades_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("range_windows", vec![dataset.range_windows_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    Ok(ctx)
}

pub fn blindspot_workloads() -> &'static [WorkloadDef<'static>] {
    &[
        // === Group A: Zipf skew & adversarial key distributions ===
        WorkloadDef {
            name: "z01_agg_uniform_control",
            sql: "SELECT uniform_k, COUNT(*) AS c, SUM(amount) AS s, AVG(amount) AS a
                  FROM skew_events
                  GROUP BY uniform_k
                  ORDER BY c DESC, uniform_k ASC
                  LIMIT 50",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z02_agg_zipf12",
            sql: "SELECT zipf_12_k, COUNT(*) AS c, SUM(amount) AS s, AVG(amount) AS a
                  FROM skew_events
                  GROUP BY zipf_12_k
                  ORDER BY c DESC, zipf_12_k ASC
                  LIMIT 50",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z03_agg_zipf20_extreme",
            sql: "SELECT zipf_20_k, COUNT(*) AS c, SUM(amount) AS s, AVG(amount) AS a
                  FROM skew_events
                  GROUP BY zipf_20_k
                  ORDER BY c DESC, zipf_20_k ASC
                  LIMIT 50",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z04_agg_null_heavy_50pct",
            sql: "SELECT null_heavy_k, COUNT(*) AS c, SUM(amount) AS s
                  FROM skew_events
                  GROUP BY null_heavy_k
                  ORDER BY c DESC, null_heavy_k ASC NULLS FIRST
                  LIMIT 50",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z05_agg_zipf_str_high_ndv",
            sql: "SELECT zipf_str, COUNT(*) AS c, SUM(amount) AS s
                  FROM skew_events
                  GROUP BY zipf_str
                  ORDER BY c DESC, zipf_str ASC
                  LIMIT 50",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z06_join_probe_uniform_control",
            sql: "SELECT d.dim_group, COUNT(*) AS c, SUM(e.amount * d.dim_weight) AS s
                  FROM skew_events e
                  JOIN skew_dim d ON e.uniform_k = d.dim_k
                  GROUP BY d.dim_group
                  ORDER BY d.dim_group",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z07_join_probe_zipf15",
            sql: "SELECT d.dim_group, COUNT(*) AS c, SUM(e.amount * d.dim_weight) AS s
                  FROM skew_events e
                  JOIN skew_dim d ON e.zipf_15_k = d.dim_k
                  GROUP BY d.dim_group
                  ORDER BY d.dim_group",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z08_join_probe_zipf20_left_residual",
            sql: "SELECT COALESCE(d.dim_group, 'NONE') AS g, COUNT(*) AS c, SUM(e.amount) AS s
                  FROM skew_events e
                  LEFT JOIN skew_dim d
                    ON e.zipf_20_k = d.dim_k AND e.amount > d.dim_weight
                  GROUP BY 1
                  ORDER BY 1",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z09_join_many_to_many_zipf",
            sql: "SELECT d.dup_tag, COUNT(*) AS c, SUM(e.amount + d.dup_val) AS s
                  FROM skew_events e
                  JOIN skew_dim_dup d ON e.zipf_12_k = d.dim_k
                  WHERE e.zipf_12_k > 10
                  GROUP BY d.dup_tag
                  ORDER BY d.dup_tag",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z10_join_null_heavy_anti",
            sql: "SELECT COUNT(*) AS unmatched, SUM(e.amount) AS s
                  FROM skew_events e
                  WHERE NOT EXISTS (
                      SELECT 1 FROM skew_dim d
                      WHERE d.dim_k = e.null_heavy_k AND d.dim_group = 'G0'
                  )",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z11_distinct_zipf15_multi",
            sql: "SELECT COUNT(*) FROM (
                      SELECT DISTINCT zipf_15_k, zipf_str FROM skew_events
                  ) t",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z12_window_zipf15_giant_part",
            sql: "SELECT SUM(rn), SUM(running_amt) FROM (
                      SELECT ROW_NUMBER() OVER (PARTITION BY zipf_15_k ORDER BY event_ts, row_id) AS rn,
                             SUM(amount) OVER (PARTITION BY zipf_15_k ORDER BY event_ts, row_id) AS running_amt
                      FROM skew_events
                  ) t",
            spill_workload: false,
        },
        WorkloadDef {
            name: "z13_sort_zipf20_heavy_ties",
            sql: "SELECT zipf_20_k, zipf_str, amount, row_id
                  FROM skew_events
                  ORDER BY zipf_20_k ASC, zipf_str ASC, amount DESC, row_id ASC
                  LIMIT 200",
            spill_workload: false,
        },
        // === Group B: Non-TPC query patterns ===
        WorkloadDef {
            name: "p01_asof_join_zipf_inner",
            sql: "SELECT COUNT(*) AS matched, SUM(t.qty * q.bid) AS notional
                  FROM trades t
                  ASOF INNER JOIN quotes q
                    ON t.symbol_id = q.symbol_id AND q.quote_ts <= t.trade_ts",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p02_asof_join_zipf_left",
            sql: "SELECT COUNT(*) AS total, COUNT(q.bid) AS matched, SUM(COALESCE(q.bid, 0.0)) AS s
                  FROM trades t
                  LEFT ASOF JOIN quotes q
                    ON t.symbol_id = q.symbol_id AND t.trade_ts >= q.quote_ts",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p03_range_join_between",
            sql: "SELECT COUNT(*) AS hits, SUM(e.amount) AS s
                  FROM skew_events e
                  JOIN range_windows w
                    ON (e.zipf_12_k % 20) = w.bucket_id
                   AND e.event_ts >= w.start_ts
                   AND e.event_ts <= w.end_ts",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p04_unnest_split_agg",
            sql: "SELECT u.tag, COUNT(*) AS c, SUM(e.amount) AS s
                  FROM skew_events e, UNNEST(STRING_SPLIT(e.tags_csv, ',')) AS u(tag)
                  GROUP BY u.tag
                  ORDER BY c DESC, u.tag ASC
                  LIMIT 30",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p05_grouping_sets_cube",
            sql: "SELECT zipf_08_k % 8 AS a, zipf_12_k % 16 AS b, score IS NULL AS c,
                         COUNT(*) AS cnt, SUM(amount) AS s
                  FROM skew_events
                  GROUP BY CUBE(zipf_08_k % 8, zipf_12_k % 16, score IS NULL)
                  ORDER BY a NULLS FIRST, b NULLS FIRST, c NULLS FIRST
                  LIMIT 100",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p06_multi_count_distinct",
            sql: "SELECT zipf_12_k % 64 AS g,
                         COUNT(DISTINCT uniform_k) AS d_uni,
                         COUNT(DISTINCT zipf_str) AS d_str,
                         COUNT(DISTINCT score) AS d_scr
                  FROM skew_events
                  GROUP BY 1
                  ORDER BY 1",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p07_ordered_agg_median_percentile_mode",
            sql: "SELECT zipf_12_k % 32 AS g,
                         MEDIAN(amount) AS med,
                         PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY amount) AS p95,
                         MODE() WITHIN GROUP (ORDER BY score) AS m_score
                  FROM skew_events
                  GROUP BY 1
                  ORDER BY 1",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p08_approx_distinct_and_moments",
            sql: "SELECT zipf_12_k % 64 AS g,
                         APPROX_COUNT_DISTINCT(uniform_k) > 0 AS hll_uni,
                         STDDEV_SAMP(amount) AS sd_amt,
                         CORR(amount, CAST(row_id AS DOUBLE)) AS corr_amt
                  FROM skew_events
                  GROUP BY 1
                  ORDER BY 1",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p09_qualify_topk_per_group",
            sql: "SELECT COUNT(*), SUM(amount) FROM (
                      SELECT zipf_12_k, amount
                      FROM skew_events
                      QUALIFY ROW_NUMBER() OVER (PARTITION BY zipf_12_k ORDER BY amount DESC, row_id ASC) <= 3
                  ) t",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p10_window_sliding_rows_frame",
            sql: "SELECT SUM(win_sum), SUM(win_cnt) FROM (
                      SELECT SUM(amount) OVER (
                                 PARTITION BY zipf_08_k % 64
                                 ORDER BY event_ts, row_id
                                 ROWS BETWEEN 5 PRECEDING AND 5 FOLLOWING
                             ) AS win_sum,
                             COUNT(*) OVER (
                                 PARTITION BY zipf_08_k % 64
                                 ORDER BY event_ts, row_id
                                 ROWS BETWEEN 5 PRECEDING AND 5 FOLLOWING
                             ) AS win_cnt
                      FROM skew_events
                  ) t",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p11_window_first_last_value",
            sql: "SELECT SUM(LENGTH(fv)), SUM(lv) FROM (
                      SELECT FIRST_VALUE(zipf_str) OVER (
                                 PARTITION BY zipf_12_k % 128
                                 ORDER BY event_ts, row_id
                                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                             ) AS fv,
                             LAST_VALUE(amount) OVER (
                                 PARTITION BY zipf_12_k % 128
                                 ORDER BY event_ts, row_id
                                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                             ) AS lv
                      FROM skew_events
                  ) t",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p12_large_in_list_64",
            sql: "SELECT COUNT(*), SUM(amount)
                  FROM skew_events
                  WHERE uniform_k IN (
                      1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31,
                      33, 35, 37, 39, 41, 43, 45, 47, 49, 51, 53, 55, 57, 59, 61, 63,
                      101, 103, 105, 107, 109, 111, 113, 115, 117, 119, 121, 123, 125, 127, 129, 131,
                      201, 203, 205, 207, 209, 211, 213, 215, 217, 219, 221, 223, 225, 227, 229, 231
                  ) OR zipf_12_k IN (2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32)",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p13_correlated_scalar_subquery",
            sql: "SELECT COUNT(*), SUM(d.dim_weight)
                  FROM skew_dim d
                  WHERE d.dim_k <= 2000
                    AND d.dim_weight < (
                        SELECT AVG(e.amount)
                        FROM skew_events e
                        WHERE e.zipf_12_k = d.dim_k
                    )",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p14_setops_except_intersect",
            sql: "SELECT COUNT(*) FROM (
                      (SELECT zipf_12_k AS k FROM skew_events WHERE amount > 50.0)
                      EXCEPT
                      (SELECT dim_k AS k FROM skew_dim_dup)
                  ) t",
            spill_workload: false,
        },
        WorkloadDef {
            name: "p15_pivot_static",
            sql: "SELECT * FROM (
                      SELECT e.zipf_08_k % 16 AS bucket, d.dim_group, e.amount
                      FROM skew_events e
                      JOIN skew_dim d ON e.zipf_12_k = d.dim_k
                  ) src
                  PIVOT (SUM(amount) FOR dim_group IN ('G0', 'G1', 'G2', 'G3', 'G4', 'G5', 'G6', 'G7'))
                  ORDER BY bucket",
            spill_workload: false,
        },
        // === Group C: Under-tested SQL functions ===
        WorkloadDef {
            name: "f01_regex_matches_extract",
            sql: "SELECT COUNT(*) FILTER (WHERE REGEXP_MATCHES(zipf_str, 'Alpha_00[0-9]{2}')),
                         SUM(LENGTH(COALESCE(REGEXP_EXTRACT(zipf_str, '([A-Za-z]+)_([0-9]+)', 2), '')))
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f02_string_trim_pad_concat_ws",
            sql: "SELECT SUM(LENGTH(TRIM(zipf_str))),
                         SUM(LENGTH(LPAD(CAST(zipf_12_k AS VARCHAR), 8, '0'))),
                         SUM(LENGTH(CONCAT_WS('|', TRIM(zipf_str), tags_csv)))
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f03_string_predicates_ilike",
            sql: "SELECT COUNT(*) FILTER (WHERE STARTS_WITH(zipf_str, '  User_')),
                         COUNT(*) FILTER (WHERE ENDS_WITH(zipf_str, '.COM  ')),
                         COUNT(*) FILTER (WHERE CONTAINS(zipf_str, 'Alpha_00')),
                         COUNT(*) FILTER (WHERE zipf_str ILIKE '%alpha%example%')
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f04_string_hex_repeat_octet",
            sql: "SELECT SUM(OCTET_LENGTH(HEX(TRIM(zipf_str)))),
                         SUM(LENGTH(REPEAT('ab', CAST((zipf_08_k % 5) + 1 AS BIGINT))))
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f05_temporal_trunc_diff_bin",
            sql: "SELECT COUNT(DISTINCT DATE_TRUNC('hour', event_ts)),
                         SUM(DATE_DIFF('minute', TIMESTAMP '2025-01-01 00:00:00', event_ts)),
                         COUNT(DISTINCT DATE_BIN(INTERVAL '15 minutes', event_ts, TIMESTAMP '2025-01-01 00:00:00'))
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f06_temporal_strptime_strftime",
            sql: "SELECT SUM(EXTRACT(EPOCH FROM STRPTIME(ts_text, '%Y-%m-%d %H:%M:%S'))),
                         SUM(LENGTH(STRFTIME(event_ts, '%Y-%m-%d %H:%M')))
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f07_json_parse_extract_keys",
            sql: "SELECT SUM(LENGTH(COALESCE(CAST(JSON_EXTRACT(json_text, '$.user.tier') AS VARCHAR), ''))),
                         SUM(ARRAY_LENGTH(OBJECT_KEYS(PARSE_JSON(json_text))))
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f08_math_transcendental_greatest",
            sql: "SELECT SUM(POWER(ABS(amount) + 1.0, 1.5)),
                         SUM(EXP(amount * 0.001)),
                         SUM(LOG10(ABS(amount) + 1.0)),
                         SUM(GREATEST(amount, 0.0, CAST(COALESCE(score, 0) AS DOUBLE)))
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f09_cast_roundtrip_try_cast",
            sql: "SELECT SUM(LENGTH(CAST(zipf_12_k AS VARCHAR))),
                         SUM(LENGTH(CAST(amount AS VARCHAR))),
                         SUM(COALESCE(TRY_CAST(SPLIT_PART(TRIM(zipf_str), '_', 3) AS BIGINT), 0))
                  FROM skew_events",
            spill_workload: false,
        },
        WorkloadDef {
            name: "f10_array_ops_make_slice_elem",
            sql: "SELECT SUM(ARRAY_LENGTH(ARRAY_SLICE(STRING_SPLIT(tags_csv, ','), 1, 3))),
                         SUM(COALESCE(CAST(ARRAY[zipf_12_k, uniform_k, score][2] AS BIGINT), 0))
                  FROM skew_events",
            spill_workload: false,
        },
    ]
}
