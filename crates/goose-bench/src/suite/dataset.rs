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
use goose_ir::VariantBuilder;
use goose_ir::VariantValue;
use goose_ir::parse_date32;
use goose_ir::variant::parse_json_into;
use goose_test_utils::fixtures::SplitMixRng;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde::Deserialize;
use serde::Serialize;

use crate::BenchError;
use crate::suite::MANIFEST_VERSION;
use crate::write_json_pretty;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetManifest {
    pub version: u32,
    pub seed: u64,
    pub rows: usize,
    pub row_group_size: usize,
    pub total_bytes: u64,
}

/// Returns the cached dataset's `total_bytes` if `manifest_path` and every file in
/// `required_files` exist and match `(version, seed, rows, row_group_size)`.
pub(crate) fn load_matching_manifest(
    manifest_path: &Path,
    required_files: &[&Path],
    version: u32,
    seed: u64,
    rows: usize,
    row_group_size: usize,
) -> Option<u64> {
    if !manifest_path.exists() || !required_files.iter().all(|p| p.exists()) {
        return None;
    }
    let raw = std::fs::read_to_string(manifest_path).ok()?;
    let m: DatasetManifest = serde_json::from_str(&raw).ok()?;
    (m.version == version && m.seed == seed && m.rows == rows && m.row_group_size == row_group_size)
        .then_some(m.total_bytes)
}

pub(crate) fn save_manifest(
    manifest_path: &Path,
    files: &[&Path],
    version: u32,
    seed: u64,
    rows: usize,
    row_group_size: usize,
) -> exn::Result<u64, BenchError> {
    let mut total_bytes = 0u64;
    for p in files {
        total_bytes = total_bytes.saturating_add(
            std::fs::metadata(p)
                .map_err(|e| BenchError::internal(format!("Metadata error {}: {e}", p.display())))?
                .len(),
        );
    }
    let manifest = DatasetManifest {
        version,
        seed,
        rows,
        row_group_size,
        total_bytes,
    };
    write_json_pretty(manifest_path, &manifest)?;
    Ok(total_bytes)
}

#[derive(Debug, Clone)]
pub struct BenchDataset {
    pub dir: PathBuf,
    pub fact_parquet: PathBuf,
    pub users_parquet: PathBuf,
    pub skus_parquet: PathBuf,
    pub blocked_parquet: PathBuf,
    pub total_bytes: u64,
    pub cache_reused: bool,
}

fn parse_variant_val(s: &str) -> exn::Result<VariantValue, BenchError> {
    let mut b = VariantBuilder::new();
    parse_json_into(s, &mut b)
        .map_err(|e| BenchError::internal(format!("Variant parse error: {e}")))?;
    b.finish()
        .map_err(|e| BenchError::internal(format!("Variant size error: {e}")).into())
}

/// Generates or loads a deterministic fixed-seed Parquet benchmark dataset in `dir`.
pub fn generate_or_load_dataset(
    dir: &Path,
    seed: u64,
    rows: usize,
    row_group_size: usize,
) -> exn::Result<BenchDataset, BenchError> {
    std::fs::create_dir_all(dir)
        .map_err(|e| BenchError::internal(format!("Failed to create {}: {e}", dir.display())))?;

    let fact_parquet = dir.join("fact_events.parquet");
    let users_parquet = dir.join("dim_users.parquet");
    let skus_parquet = dir.join("dim_skus.parquet");
    let blocked_parquet = dir.join("blocked_users.parquet");
    let manifest_path = dir.join("manifest.json");
    let files = [
        fact_parquet.as_path(),
        users_parquet.as_path(),
        skus_parquet.as_path(),
        blocked_parquet.as_path(),
    ];

    if let Some(total_bytes) = load_matching_manifest(
        &manifest_path,
        &files,
        MANIFEST_VERSION,
        seed,
        rows,
        row_group_size,
    ) {
        return Ok(BenchDataset {
            dir: dir.to_path_buf(),
            fact_parquet,
            users_parquet,
            skus_parquet,
            blocked_parquet,
            total_bytes,
            cache_reused: true,
        });
    }

    let mut rng = SplitMixRng::from_raw_seed(seed);
    let user_count = (rows / 20).clamp(1_000, 50_000);
    let sku_count = (rows / 50).clamp(250, 10_000);

    // 1. dim_users
    let users_schema = Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("segment", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("is_blocked", DataType::Boolean, false),
    ]);
    let segments = ["ENTERPRISE", "MIDMARKET", "SMB", "CONSUMER", "STARTUP"];
    let countries = ["US", "DE", "JP", "SG", "GB", "FR", "CA", "AU", "BR", "IN"];
    let mut u_id = Vec::with_capacity(user_count);
    let mut u_seg = Vec::with_capacity(user_count);
    let mut u_ctry = Vec::with_capacity(user_count);
    let mut u_blk = Vec::with_capacity(user_count);
    let mut blocked_ids = Vec::with_capacity(user_count / 5 + 1);

    for idx in 0..user_count {
        let uid = (idx as i64) + 1;
        let r = rng.next_u64();
        let blocked = (r % 100) < 15;
        if blocked {
            blocked_ids.push(ScalarValue::Int64(uid));
        }
        u_id.push(ScalarValue::Int64(uid));
        u_seg.push(ScalarValue::Utf8(
            segments[((r >> 8) as usize) % segments.len()].into(),
        ));
        u_ctry.push(ScalarValue::Utf8(
            countries[((r >> 16) as usize) % countries.len()].into(),
        ));
        u_blk.push(ScalarValue::Boolean(blocked));
    }
    let users_batch = RowVector::new_with_rows(
        Arc::new(users_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &u_id).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &u_seg).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &u_ctry).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Boolean, &u_blk).map_err(BenchError::from_vector)?,
        ],
        user_count,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(
        &users_parquet,
        &users_schema,
        &[users_batch],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    // 2. blocked_users
    let blocked_schema = Schema::new(vec![Field::new("user_id", DataType::Int64, false)]);
    let blocked_len = blocked_ids.len();
    let blocked_batch = RowVector::new_with_rows(
        Arc::new(blocked_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &blocked_ids)
                .map_err(BenchError::from_vector)?,
        ],
        blocked_len,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(
        &blocked_parquet,
        &blocked_schema,
        &[blocked_batch],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    // 3. dim_skus
    let skus_schema = Schema::new(vec![
        Field::new("sku_id", DataType::Int64, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("unit_cost", DataType::Float64, false),
    ]);
    let categories = [
        "COMPUTE",
        "STORAGE",
        "NETWORK",
        "SECURITY",
        "ANALYTICS",
        "AI_ML",
        "DEVOPS",
        "EDGE",
    ];
    let mut s_id = Vec::with_capacity(sku_count);
    let mut s_cat = Vec::with_capacity(sku_count);
    let mut s_cost = Vec::with_capacity(sku_count);
    for idx in 0..sku_count {
        let r = rng.next_u64();
        s_id.push(ScalarValue::Int64((idx as i64) + 1));
        s_cat.push(ScalarValue::Utf8(
            categories[((r >> 4) as usize) % categories.len()].into(),
        ));
        let cost = ((r % 2000) as f64 + 100.0) / 10.0;
        s_cost.push(ScalarValue::Float64(cost));
    }
    let skus_batch = RowVector::new_with_rows(
        Arc::new(skus_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &s_id).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &s_cat).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Float64, &s_cost).map_err(BenchError::from_vector)?,
        ],
        sku_count,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(&skus_parquet, &skus_schema, &[skus_batch], row_group_size)
        .map_err(BenchError::from_io)?;

    // 4. fact_events (pre-built Variant dictionary of 64 distinct docs for fast generation,
    //    monotonically ordered by event_date across row groups so ZoneMap pruning excels!)
    let fact_schema = Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new("user_id", DataType::Int64, false),
        Field::new("sku_id", DataType::Int64, false),
        Field::new("region_code", DataType::Utf8, false),
        Field::new("status_code", DataType::Utf8, false),
        Field::new("merchant_key", DataType::Utf8, false),
        Field::new("event_date", DataType::Date32, false),
        Field::new("qty", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
        Field::new("discount", DataType::Float64, false),
        Field::new("tax", DataType::Float64, false),
        Field::new("payload", DataType::Variant, false),
    ]);
    let base_date = parse_date32("2022-01-01")
        .map_err(|e| BenchError::internal(format!("Date parse error: {e}")))?;
    let regions = ["NA", "EU", "APAC", "LATAM"];
    let statuses = ["O", "F"];
    let variant_pool: Vec<VariantValue> = (0..64usize)
        .map(|i| {
            let s = format!(
                r#"{{"cat":"cat_{}","tier":{},"score":{},"tags":["t{}","b{}"]}}"#,
                i % 8,
                (i % 4) + 1,
                (i * 7) % 100,
                i % 3,
                i % 5
            );
            parse_variant_val(&s)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let merchant_pool: Vec<String> = (0..2_048usize)
        .map(|i| format!("merchant_partner_{i:04}"))
        .collect();

    let chunk_size = row_group_size.max(1_024);
    let mut batches = Vec::with_capacity(rows.div_ceil(chunk_size));
    let mut remaining = rows;
    let mut global_idx = 0usize;

    while remaining > 0 {
        let take = remaining.min(chunk_size);
        let mut f_eid = Vec::with_capacity(take);
        let mut f_uid = Vec::with_capacity(take);
        let mut f_sid = Vec::with_capacity(take);
        let mut f_reg = Vec::with_capacity(take);
        let mut f_st = Vec::with_capacity(take);
        let mut f_merch = Vec::with_capacity(take);
        let mut f_dt = Vec::with_capacity(take);
        let mut f_qty = Vec::with_capacity(take);
        let mut f_price = Vec::with_capacity(take);
        let mut f_disc = Vec::with_capacity(take);
        let mut f_tax = Vec::with_capacity(take);
        let mut f_var = Vec::with_capacity(take);

        for _ in 0..take {
            let r1 = rng.next_u64();
            let r2 = rng.next_u64();
            let day_offset = ((global_idx as u64) * 1_460 / (rows.max(1) as u64)) as i32;
            f_eid.push(ScalarValue::Int64((global_idx as i64) + 1));
            f_uid.push(ScalarValue::Int64(((r1 % (user_count as u64)) + 1) as i64));
            f_sid.push(ScalarValue::Int64(
                (((r1 >> 20) % (sku_count as u64)) + 1) as i64,
            ));
            f_reg.push(ScalarValue::Utf8(
                regions[((r1 >> 40) as usize) % regions.len()].into(),
            ));
            f_st.push(ScalarValue::Utf8(
                statuses[((r1 >> 48) as usize) % statuses.len()].into(),
            ));
            f_merch.push(ScalarValue::Utf8(
                merchant_pool[(r2 as usize) % merchant_pool.len()].clone(),
            ));
            f_dt.push(ScalarValue::Date32(base_date + day_offset));
            f_qty.push(ScalarValue::Int64(((r2 >> 12) % 50 + 1) as i64));
            let price = (((r2 >> 20) % 4_900) as f64 + 100.0) / 10.0;
            f_price.push(ScalarValue::Float64(price));
            let disc = (((r2 >> 36) % 11) as f64) / 100.0;
            f_disc.push(ScalarValue::Float64(disc));
            let tax = (((r2 >> 44) % 9) as f64) / 100.0;
            f_tax.push(ScalarValue::Float64(tax));
            f_var.push(ScalarValue::Variant(
                variant_pool[((r2 >> 52) as usize) % variant_pool.len()].clone(),
            ));
            global_idx += 1;
        }

        let batch = RowVector::new_with_rows(
            Arc::new(fact_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &f_eid).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &f_uid).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &f_sid).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &f_reg).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &f_st).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &f_merch).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Date32, &f_dt).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &f_qty).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Float64, &f_price)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Float64, &f_disc)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Float64, &f_tax)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Variant, &f_var)
                    .map_err(BenchError::from_vector)?,
            ],
            take,
        )
        .map_err(BenchError::from_vector)?;
        batches.push(batch);
        remaining -= take;
    }

    write_parquet_file(&fact_parquet, &fact_schema, &batches, row_group_size)
        .map_err(BenchError::from_io)?;

    let total_bytes = save_manifest(
        &manifest_path,
        &files,
        MANIFEST_VERSION,
        seed,
        rows,
        row_group_size,
    )?;

    Ok(BenchDataset {
        dir: dir.to_path_buf(),
        fact_parquet,
        users_parquet,
        skus_parquet,
        blocked_parquet,
        total_bytes,
        cache_reused: false,
    })
}

pub(crate) fn build_context(
    dataset: &BenchDataset,
    threads: usize,
    spill_dir: Option<&Path>,
    memory_limit_bytes: Option<usize>,
    disabled_fast_paths: FastPathSet,
) -> exn::Result<SessionContext, BenchError> {
    let mut cfg = ExecutionConfig::default()
        .with_disabled_fast_paths(disabled_fast_paths)
        .with_num_drivers(threads.max(1))
        .with_morsel_size(32_768)
        .with_batch_size(4_096);
    if let Some(lim) = memory_limit_bytes {
        cfg = cfg.with_memory_limit_bytes(Some(lim));
    }
    let mut ctx = SessionContext::with_config(cfg);
    if let Some(sd) = spill_dir {
        ctx = ctx.with_spill_dir(sd);
    }
    ctx.register_parquet("fact_events", vec![dataset.fact_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("dim_users", vec![dataset.users_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("dim_skus", vec![dataset.skus_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("blocked_users", vec![dataset.blocked_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    Ok(ctx)
}
