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

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPathSet;
use goose_test_utils::Comparison;
use serde::Deserialize;
use serde::Serialize;

use crate::BenchError;
use crate::suite::FloatTolerance;

/// An immutable input revision, its nominal size, and the SQL evaluated against it.
/// Local paths are relative to the manifest. Iceberg tables must pin a snapshot for execution.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QuerySuite {
    pub(crate) dataset: String,
    pub(crate) input_rows: usize,
    pub(crate) input_bytes: u64,
    memory_limit_bytes: usize,
    tables: BTreeMap<String, Table>,
    pub(crate) queries: BTreeMap<String, String>,
    /// Bounds on float result columns whose values depend on parallel reduction order, by
    /// query name. Every other column must reproduce exactly.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) float_tolerances: BTreeMap<String, ManifestTolerance>,
}

/// One query's bounded float columns: exactly one of `ulp` or `relative`, and the reason the
/// result depends on evaluation order.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManifestTolerance {
    pub(crate) columns: Vec<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ulp: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    relative: Option<f64>,
    justification: String,
}

/// `Comparison` carries a static justification; the manifest's own text is validated on load.
const MANIFEST_TOLERANCE: &str = "declared by the query suite manifest";

impl ManifestTolerance {
    pub(crate) fn comparison(&self) -> Comparison {
        match (self.ulp, self.relative) {
            (Some(max), None) => Comparison::Ulp {
                max,
                justification: MANIFEST_TOLERANCE,
            },
            (None, Some(max)) => Comparison::Relative {
                max,
                justification: MANIFEST_TOLERANCE,
            },
            // `validate` rejects both and neither before any query runs.
            _ => Comparison::Exact,
        }
    }

    fn validate(&self, name: &str) -> exn::Result<(), BenchError> {
        if self.ulp.is_some() == self.relative.is_some() {
            exn::bail!(BenchError::internal(format!(
                "Float tolerance for {name} needs exactly one of ulp or relative"
            )));
        }
        if self.justification.split_whitespace().count() < 3 {
            exn::bail!(BenchError::internal(format!(
                "Float tolerance for {name} needs a justification of at least three words"
            )));
        }
        self.comparison()
            .validate()
            .map_err(|err| BenchError::internal(format!("Float tolerance for {name}: {err}")))?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "format", rename_all = "lowercase", deny_unknown_fields)]
enum Table {
    Parquet {
        files: Vec<PathBuf>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        file_sizes: BTreeMap<PathBuf, u64>,
    },
    Goose {
        file: PathBuf,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        table: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file_size: Option<u64>,
    },
    Iceberg {
        root: PathBuf,
        snapshot_id: Option<i64>,
    },
}

impl QuerySuite {
    pub(crate) fn tolerances(&self) -> Vec<FloatTolerance<'_>> {
        self.float_tolerances
            .iter()
            .map(|(name, tolerance)| FloatTolerance {
                workload: name,
                columns: &tolerance.columns,
                comparison: tolerance.comparison(),
            })
            .collect()
    }

    pub(crate) fn load(path: &Path) -> exn::Result<(Self, PathBuf), BenchError> {
        let data = std::fs::read(path)
            .map_err(|e| BenchError::internal(format!("Read {}: {e}", path.display())))?;
        let suite: Self = serde_json::from_slice(&data).map_err(|e| {
            BenchError::internal(format!("Invalid query suite {}: {e}", path.display()))
        })?;
        if suite.dataset.trim().is_empty()
            || suite.tables.is_empty()
            || suite.queries.is_empty()
            || suite.memory_limit_bytes == 0
        {
            exn::bail!(BenchError::internal(
                "Query suite requires a dataset ID, tables, queries and a positive memory budget"
            ));
        }
        for (name, tolerance) in &suite.float_tolerances {
            if !suite.queries.contains_key(name) {
                exn::bail!(BenchError::internal(format!(
                    "Float tolerance names unknown query {name}"
                )));
            }
            tolerance.validate(name)?;
        }
        let root = path.parent().unwrap_or(Path::new("."));
        for (name, table) in &suite.tables {
            match table {
                Table::Parquet { files, file_sizes } => {
                    for (file, expected) in file_sizes {
                        if !files.contains(file) {
                            exn::bail!(BenchError::internal(format!(
                                "Undeclared file size entry in {name}: {}",
                                file.display()
                            )));
                        }
                        let actual = std::fs::metadata(root.join(file))
                            .map_err(|e| {
                                BenchError::internal(format!(
                                    "Read size for {}: {e}",
                                    file.display()
                                ))
                            })?
                            .len();
                        if actual != *expected {
                            exn::bail!(BenchError::internal(format!(
                                "Input {} has {actual} bytes; expected {expected}",
                                file.display()
                            )));
                        }
                    }
                }
                Table::Goose {
                    file,
                    file_size: Some(expected),
                    ..
                } => {
                    let actual = std::fs::metadata(root.join(file))
                        .map_err(|e| {
                            BenchError::internal(format!("Read size for {}: {e}", file.display()))
                        })?
                        .len();
                    if actual != *expected {
                        exn::bail!(BenchError::internal(format!(
                            "Input {} has {actual} bytes; expected {expected}",
                            file.display()
                        )));
                    }
                }
                Table::Goose {
                    file_size: None, ..
                } => {}
                Table::Iceberg {
                    snapshot_id: None, ..
                } => {
                    exn::bail!(BenchError::internal(format!(
                        "Iceberg table {name} requires a snapshot_id"
                    )));
                }
                Table::Iceberg { .. } => {}
            }
        }
        Ok((suite, root.to_owned()))
    }

    pub(crate) fn context(
        &self,
        root: &Path,
        scratch: &Path,
        threads: usize,
        disabled_fast_paths: FastPathSet,
    ) -> exn::Result<SessionContext, BenchError> {
        let cfg = ExecutionConfig::default()
            .with_disabled_fast_paths(disabled_fast_paths)
            .with_num_drivers(threads.max(1))
            .with_memory_limit_bytes(Some(self.memory_limit_bytes));
        let mut ctx = SessionContext::with_config(cfg).with_spill_dir(scratch);
        for (name, table) in &self.tables {
            match table {
                Table::Parquet { files, .. } => {
                    if files.is_empty() {
                        exn::bail!(BenchError::internal(format!(
                            "No Parquet inputs for {name}"
                        )));
                    }
                    ctx.register_parquet(name, files.iter().map(|file| root.join(file)).collect())
                }
                Table::Goose { file, .. } => ctx.register_goose(name, root.join(file)),
                Table::Iceberg {
                    root: dir,
                    snapshot_id,
                } => ctx.register_iceberg(name, root.join(dir), *snapshot_id),
            }
            .map_err(BenchError::from_dataframe)?;
        }
        Ok(ctx)
    }
}
