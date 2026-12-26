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

//! Shared Star Schema Benchmark (SSB) sharding, table discovery, and session registration helpers.

use std::path::Path;
use std::path::PathBuf;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;

use crate::BenchError;

/// The five SSB tables in registration order.
pub const SSB_TABLES: [&str; 5] = ["ddate", "customer", "supplier", "part", "lineorder"];

/// Half-open row range for a zero-based shard.
pub fn shard_row_range(shard: usize, shards: usize, rows: usize) -> (usize, usize) {
    let partition = |i| ((i as u128 * rows as u128) / shards as u128) as usize;
    (partition(shard), partition(shard + 1))
}

/// Discovers Parquet files for one SSB table in either sharded (`<table>/*.parquet`) or
/// single-file (`<table>.parquet`) layout.
pub fn discover_ssb_table(data_dir: &Path, table: &str) -> Option<Vec<PathBuf>> {
    let dir = data_dir.join(table);
    if dir.is_dir() {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
            .ok()?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("parquet"))
            .collect();
        files.sort();
        if !files.is_empty() {
            return Some(files);
        }
    }
    let single = data_dir.join(format!("{table}.parquet"));
    if single.is_file() {
        return Some(vec![single]);
    }
    None
}

/// Discovered Parquet file lists for all five SSB tables.
#[derive(Debug, Clone)]
pub struct SsbPaths {
    pub ddate: Vec<PathBuf>,
    pub customer: Vec<PathBuf>,
    pub supplier: Vec<PathBuf>,
    pub part: Vec<PathBuf>,
    pub lineorder: Vec<PathBuf>,
}

impl SsbPaths {
    pub fn as_pairs(&self) -> [(&'static str, Vec<PathBuf>); 5] {
        [
            ("ddate", self.ddate.clone()),
            ("customer", self.customer.clone()),
            ("supplier", self.supplier.clone()),
            ("part", self.part.clone()),
            ("lineorder", self.lineorder.clone()),
        ]
    }

    pub fn register(&self, ctx: &mut SessionContext) -> exn::Result<(), BenchError> {
        for (name, files) in self.as_pairs() {
            ctx.register_parquet(name, files)
                .map_err(BenchError::from_dataframe)?;
        }
        Ok(())
    }
}

/// Opens a [`SessionContext`] with all five SSB Parquet tables registered from `data_dir`.
pub fn open_ssb_context(
    data_dir: &Path,
    cfg: &ExecutionConfig,
) -> exn::Result<SessionContext, BenchError> {
    let mut ctx = SessionContext::with_config(cfg.clone());
    for tbl in SSB_TABLES {
        let files = discover_ssb_table(data_dir, tbl).ok_or_else(|| {
            BenchError::internal(format!(
                "Could not find {tbl}.parquet or {tbl}/ under {}",
                data_dir.display()
            ))
        })?;
        ctx.register_parquet(tbl, files)
            .map_err(BenchError::from_dataframe)?;
    }
    Ok(ctx)
}
