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

//! Seeded state-machine linearizability fuzzer for Iceberg v2/v3 DML, schema evolution,
//! partition spec evolution, nested `Variant` columns (`struct`/`list`/`map`), compaction,
//! zero-copy cloning, incremental snapshot diffs (`IcebergDiffTableSource`), metadata tables,
//! concurrent OCC conflicts, and true multi-actor simulated object-store fault injection.
//!
//! Scale via `GOOSE_ICEBERG_FUZZ_SEEDS` (default `32` in PR CI; run `>= 1500` locally or in
//! nightly correctness sweeps) and replay any single seed deterministically via
//! `GOOSE_ICEBERG_FUZZ_SEED=<seed>`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::Arc;

use goose_io::IoMorsel;
use goose_io::OpenDalObjectStore;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::ColumnChange;
use goose_ir::ColumnName;
use goose_ir::ColumnType;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IcebergBaseSpec;
use goose_ir::PartitionConfig;
use goose_ir::PartitionTransform;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_ir::TableChange;
use goose_ir::WriteOriginWire;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::plan::IcebergTemporalType;
use goose_ir::runtime::SplitMix64;
use goose_ir::variant::VariantRef;
use goose_ir::variant::parse_json;
use goose_lakehouse::IcebergCloneRequest;
use goose_lakehouse::IcebergDiffTableSource;
use goose_lakehouse::IcebergMetadataTable;
use goose_lakehouse::IcebergSnapshotSelector;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::clone_iceberg_table;
use goose_lakehouse::iceberg::CompactionGroupTask;
use goose_lakehouse::iceberg::DataCompactionConfig;
use goose_lakehouse::iceberg::DmlConflictPolicy;
use goose_lakehouse::iceberg::DmlStagingMetadata;
use goose_lakehouse::iceberg::IcebergDmlPolicy;
use goose_lakehouse::iceberg::IcebergDmlRequest;
use goose_lakehouse::iceberg::cleanup_aborted_remote_compaction;
use goose_lakehouse::iceberg::commit_data_compaction_location;
use goose_lakehouse::iceberg::commit_iceberg_dml_location;
use goose_lakehouse::iceberg::compact::CompactionRun;
use goose_lakehouse::iceberg::execute_compaction_group_location;
use goose_lakehouse::iceberg::expire_snapshots_location;
use goose_lakehouse::iceberg::manifest::read_manifest_file_from_store;
use goose_lakehouse::iceberg::manifest::read_manifest_list_from_store;
use goose_lakehouse::iceberg::metadata::IcebergField;
use goose_lakehouse::iceberg::metadata::IcebergSchema;
use goose_lakehouse::iceberg::metadata::find_latest_metadata_location_in_store;
use goose_lakehouse::iceberg::metadata::path_to_file_uri;
use goose_lakehouse::iceberg::plan_data_compaction_location;
use goose_lakehouse::iceberg::remote_compaction_staging_dir;
use goose_lakehouse::iceberg::remove_orphan_files_location;
use goose_lakehouse::iceberg::stage_dml_batches_to_parquet;
use goose_lakehouse::iceberg::stage_dml_batches_with_row_ids;
use goose_lakehouse::iceberg::writer::alter_table;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::Vector;
use parking_lot::Mutex;

use super::world::BUCKET;
use super::world::EPOCH_MS;
use super::world::Faults;
use super::world::World;
use crate::common::TestDir;

const DEFAULT_SEEDS: u64 = 32;
const PARALLEL_WORKERS: usize = 8;

/// Logical column flavor tracked by the golden state machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ColKind {
    Id,
    Int32,
    Int64,
    Float32,
    Float64,
    Date32,
    TimestampMicros,
    Decimal9,
    Decimal18,
    Utf8,
    StructS,
    MapM,
    ListL,
}

impl ColKind {
    fn ir_type(self) -> DataType {
        match self {
            Self::Id | Self::Int64 => DataType::Int64,
            Self::Int32 => DataType::Int32,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Date32 => DataType::Date32,
            Self::TimestampMicros => DataType::TimestampMicros,
            Self::Decimal9 => DataType::Decimal(9, 2),
            Self::Decimal18 => DataType::Decimal(18, 2),
            Self::Utf8 => DataType::Utf8,
            Self::StructS | Self::MapM | Self::ListL => DataType::Variant,
        }
    }

    fn is_nested(self) -> bool {
        matches!(self, Self::StructS | Self::MapM | Self::ListL)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct GoldenCol {
    field_id: i32,
    name: String,
    kind: ColKind,
    required: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct GoldenPartition {
    source_field_id: i32,
    partition_field_name: String,
    transform: PartitionTransform,
}

/// Canonical logical row keyed by `id` (`field_id == 1`).
#[derive(Clone, Debug)]
struct GoldenRow {
    /// Values indexed by Iceberg `field_id` so renames/drops/re-adds remain exact.
    values: BTreeMap<i32, ScalarValue>,
    /// Preserved Iceberg v3 `_row_id` once observed from the table.
    row_id: Option<i64>,
}

#[derive(Clone, Debug)]
struct GoldenSnapshot {
    schema: Vec<GoldenCol>,
    rows: BTreeMap<i64, GoldenRow>,
    sequence_number: i64,
    parent_snapshot_id: Option<i64>,
}

#[derive(Clone, Debug)]
struct GoldenState {
    format_version: u8,
    table_uuid: String,
    schema: Vec<GoldenCol>,
    partitions: Vec<GoldenPartition>,
    current_schema_id: i32,
    next_field_id: i32,
    live_rows: BTreeMap<i64, GoldenRow>,
    snapshots: BTreeMap<i64, GoldenSnapshot>,
    snapshot_order: Vec<i64>,
    current_snapshot_id: Option<i64>,
    last_sequence_number: i64,
    min_next_row_id: i64,
    seen_row_ids: BTreeSet<i64>,
    next_logical_id: i64,
    dropped_names: Vec<String>,
    /// Zero-copy clones created from this table: `(clone_loc, schema, expected_rows)`.
    clones: Vec<(String, Vec<GoldenCol>, BTreeMap<i64, GoldenRow>)>,
}

impl GoldenState {
    fn sink_options(&self, spec_id: i32, bind_spec: bool) -> SinkOptions {
        let iceberg_partitions = self
            .partitions
            .iter()
            .filter_map(|p| {
                let col = self
                    .schema
                    .iter()
                    .find(|c| c.field_id == p.source_field_id)?;
                Some(PartitionConfig {
                    source_col: col.name.clone(),
                    partition_field_name: p.partition_field_name.clone(),
                    transform: p.transform,
                })
            })
            .collect();
        let mut opts = SinkOptions {
            iceberg_partitions,
            ..Default::default()
        };
        if bind_spec {
            for c in &self.schema {
                if c.kind == ColKind::TimestampMicros {
                    opts.iceberg_temporal_columns
                        .insert(c.name.clone(), IcebergTemporalType::Timestamp);
                }
            }
            opts.iceberg_base_spec = Some(Box::new(IcebergBaseSpec {
                spec_id,
                table_uuid: self.table_uuid.clone().into_boxed_str(),
            }));
        }
        opts
    }
}

#[derive(Clone, Debug)]
enum InvalidKind {
    NullRequiredId,
    NullRequiredStructChild,
    UnknownStructField,
    DuplicateTypedMapKey,
}

#[derive(Clone, Copy, Debug)]
enum CowMode {
    AlwaysCow,
    MixedHalf,
    AlwaysMergeOnRead,
}

impl CowMode {
    fn ratio(self) -> f64 {
        match self {
            Self::AlwaysCow => 0.0,
            Self::MixedHalf => 0.5,
            Self::AlwaysMergeOnRead => 1.0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum OccIntervening {
    AlterAddCol,
    AlterDropCol,
    AlterWidenInt32,
    AlterAddPartition,
    Optimize,
    DisjointInsert,
    DisjointDelete,
    OverlappingDelete,
}

#[derive(Clone, Copy, Debug)]
enum DualS3Pair {
    InsertVsInsert,
    InsertVsOptimize,
    DeleteVsInsert,
    DisjointDeleteVsDelete,
}

#[derive(Clone, Debug)]
enum FuzzOp {
    Insert {
        count: usize,
        rng_seed: u64,
    },
    Overwrite {
        count: usize,
        rng_seed: u64,
    },
    InvalidInsert {
        kind: InvalidKind,
    },
    Delete {
        pick_seed: u64,
        max_rows: usize,
        cow: CowMode,
    },
    DeleteAll {
        cow: CowMode,
    },
    Update {
        pick_seed: u64,
        max_rows: usize,
        cow: CowMode,
    },
    Merge {
        pick_seed: u64,
        delete_n: usize,
        update_n: usize,
        insert_n: usize,
        cow: CowMode,
    },
    AlterAdd {
        reuse_dropped: bool,
        kind_pick: u8,
        tag_id: u32,
    },
    AlterRename {
        col_pick: usize,
        tag_id: u32,
    },
    AlterDrop {
        col_pick: usize,
    },
    AlterWidenInt32,
    AlterWidenFloat32,
    AlterWidenDecimal,
    AlterDropNotNull {
        col_pick: usize,
    },
    AlterAddPartition {
        pick: u8,
    },
    AlterDropPartition {
        pick: usize,
    },
    ToggleWriteFormat {
        use_goose: bool,
    },
    ExpireSnapshots,
    RemoveOrphans,
    BurstInserts {
        rng_seed: u64,
    },
    Optimize,
    CloneCheck {
        historical: bool,
        mutate_seed: u64,
    },
    ConcurrentOcc {
        intervening: OccIntervening,
        policy: DmlConflictPolicy,
        stale_update: bool,
        pick_seed: u64,
    },
    ConcurrentDualS3 {
        pair: DualS3Pair,
        policy: DmlConflictPolicy,
        pick_seed: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BackendMode {
    Local,
    SimulatedS3 { fault_budget: usize },
}

#[derive(Clone, Debug)]
struct HistoryPlan {
    seed: u64,
    format_version: u8,
    has_nested: bool,
    backend: BackendMode,
    ops: Vec<FuzzOp>,
}

fn replay_banner(seed: u64) -> String {
    format!(
        "replay=GOOSE_ICEBERG_FUZZ_SEED={seed} GOOSE_ICEBERG_FUZZ_SEEDS=1 cargo test --locked -p goose-io --test it dst_iceberg::linearizability::iceberg_v2_v3_linearizability_fuzzer -- --nocapture"
    )
}

fn pick_cow(rng: &mut SplitMix64) -> CowMode {
    match rng.below(3) {
        0 => CowMode::AlwaysCow,
        1 => CowMode::MixedHalf,
        _ => CowMode::AlwaysMergeOnRead,
    }
}

fn generate_plan(seed: u64) -> HistoryPlan {
    let mut rng = SplitMix64::new(SplitMix64::mix(seed ^ 0xF5_1CEB_E260_0003));
    let format_version = if rng.below(2) == 0 { 2 } else { 3 };
    // 60% nested Struct/Map/List, 40% flat (allows testing mixed `.goose` + `.parquet` format!).
    let has_nested = rng.below(10) < 6;
    // 25% of seeds drive the simulated S3 fault-injecting backend with transient/CAS faults
    // and true lockstep 2-actor concurrency.
    let backend = if rng.below(4) == 0 {
        BackendMode::SimulatedS3 {
            fault_budget: 2 + rng.below(3) as usize,
        }
    } else {
        BackendMode::Local
    };
    let step_count = match backend {
        BackendMode::Local => 12 + rng.below(10) as usize,
        BackendMode::SimulatedS3 { .. } => 8 + rng.below(6) as usize,
    };
    let mut ops = Vec::with_capacity(step_count);
    // Dedicate 15% of seeds to high-density "partition -> insert -> widen -> MoR DML" sequences
    // so multi-step type-promotion + partitioned delete interactions are stressed every run.
    let start_step = if rng.below(100) < 15 && step_count >= 6 {
        let (part_pick, widen_op) = match rng.below(4) {
            0 => (9u8, FuzzOp::AlterWidenDecimal), // Identity(dec) -> Decimal(9,2) -> (18,2)
            1 => (8u8, FuzzOp::AlterWidenDecimal), // Truncate(100, dec) -> Decimal(9,2) -> (18,2)
            2 => (10u8, FuzzOp::AlterWidenInt32),  // Identity(val) -> Int32 -> Int64
            _ => (11u8, FuzzOp::AlterWidenFloat32), // Identity(flt) -> Float32 -> Float64
        };
        ops.push(FuzzOp::AlterAddPartition { pick: part_pick });
        // Insert enough rows so multiple rows share a partition file (ensuring MoR writes a
        // delete file / Puffin DV instead of dropping a 1-row data file outright).
        ops.push(FuzzOp::Insert {
            count: 16,
            rng_seed: rng.next_u64(),
        });
        ops.push(widen_op);
        ops.push(FuzzOp::Delete {
            pick_seed: rng.next_u64(),
            max_rows: 1,
            cow: CowMode::AlwaysMergeOnRead,
        });
        ops.push(FuzzOp::Update {
            pick_seed: rng.next_u64(),
            max_rows: 2,
            cow: CowMode::AlwaysMergeOnRead,
        });
        5
    } else {
        ops.push(FuzzOp::Insert {
            count: 3 + rng.below(5) as usize,
            rng_seed: rng.next_u64(),
        });
        1
    };
    for step in start_step..step_count {
        let roll = rng.below(100);
        let op = if roll < 13 {
            FuzzOp::Insert {
                count: 1 + rng.below(5) as usize,
                rng_seed: rng.next_u64(),
            }
        } else if roll < 17 {
            FuzzOp::Overwrite {
                count: 2 + rng.below(4) as usize,
                rng_seed: rng.next_u64(),
            }
        } else if roll < 20 {
            let kind = match rng.below(4) {
                0 => InvalidKind::NullRequiredId,
                1 if has_nested => InvalidKind::NullRequiredStructChild,
                2 if has_nested => InvalidKind::UnknownStructField,
                _ if has_nested => InvalidKind::DuplicateTypedMapKey,
                _ => InvalidKind::NullRequiredId,
            };
            FuzzOp::InvalidInsert { kind }
        } else if roll < 30 {
            FuzzOp::Delete {
                pick_seed: rng.next_u64(),
                max_rows: 1 + rng.below(3) as usize,
                cow: pick_cow(&mut rng),
            }
        } else if roll < 33 {
            FuzzOp::DeleteAll {
                cow: pick_cow(&mut rng),
            }
        } else if roll < 44 {
            FuzzOp::Update {
                pick_seed: rng.next_u64(),
                max_rows: 1 + rng.below(3) as usize,
                cow: pick_cow(&mut rng),
            }
        } else if roll < 52 {
            FuzzOp::Merge {
                pick_seed: rng.next_u64(),
                delete_n: rng.below(2) as usize,
                update_n: 1 + rng.below(2) as usize,
                insert_n: 1 + rng.below(3) as usize,
                cow: pick_cow(&mut rng),
            }
        } else if roll < 57 {
            FuzzOp::AlterAdd {
                reuse_dropped: rng.below(2) == 0,
                kind_pick: rng.below(3) as u8,
                tag_id: step as u32,
            }
        } else if roll < 61 {
            FuzzOp::AlterRename {
                col_pick: rng.below(16) as usize,
                tag_id: step as u32,
            }
        } else if roll < 65 {
            FuzzOp::AlterDrop {
                col_pick: rng.below(16) as usize,
            }
        } else if roll < 68 {
            FuzzOp::AlterWidenInt32
        } else if roll < 70 {
            FuzzOp::AlterWidenFloat32
        } else if roll < 73 {
            FuzzOp::AlterWidenDecimal
        } else if roll < 75 {
            FuzzOp::AlterDropNotNull {
                col_pick: rng.below(16) as usize,
            }
        } else if roll < 81 {
            FuzzOp::AlterAddPartition {
                pick: rng.below(13) as u8,
            }
        } else if roll < 84 {
            FuzzOp::AlterDropPartition {
                pick: rng.below(8) as usize,
            }
        } else if roll < 86 && !has_nested {
            FuzzOp::ToggleWriteFormat {
                use_goose: rng.below(2) == 0,
            }
        } else if roll < 89 {
            FuzzOp::ExpireSnapshots
        } else if roll < 91 {
            FuzzOp::RemoveOrphans
        } else if roll < 92 && matches!(backend, BackendMode::Local) {
            // Triggers `FAN_IN = 15` manifest compaction in `writer/prepare.rs::merge_candidates`.
            FuzzOp::BurstInserts {
                rng_seed: rng.next_u64(),
            }
        } else if roll < 95 {
            FuzzOp::Optimize
        } else if roll < 96 && matches!(backend, BackendMode::Local) {
            FuzzOp::CloneCheck {
                historical: rng.below(2) == 0,
                mutate_seed: rng.next_u64(),
            }
        } else if roll < 98 || matches!(backend, BackendMode::Local) {
            let intervening = match rng.below(8) {
                0 => OccIntervening::AlterAddCol,
                1 => OccIntervening::AlterDropCol,
                2 => OccIntervening::AlterWidenInt32,
                3 => OccIntervening::AlterAddPartition,
                4 => OccIntervening::Optimize,
                5 => OccIntervening::DisjointInsert,
                6 => OccIntervening::DisjointDelete,
                _ => OccIntervening::OverlappingDelete,
            };
            let policy = match rng.below(3) {
                0 => DmlConflictPolicy::Serializable,
                1 => DmlConflictPolicy::Snapshot,
                _ => DmlConflictPolicy::Disjoint,
            };
            FuzzOp::ConcurrentOcc {
                intervening,
                policy,
                stale_update: rng.below(2) == 0,
                pick_seed: rng.next_u64(),
            }
        } else {
            let pair = match rng.below(4) {
                0 => DualS3Pair::InsertVsInsert,
                1 => DualS3Pair::InsertVsOptimize,
                2 => DualS3Pair::DeleteVsInsert,
                _ => DualS3Pair::DisjointDeleteVsDelete,
            };
            let policy = match rng.below(2) {
                0 => DmlConflictPolicy::Disjoint,
                _ => DmlConflictPolicy::Serializable,
            };
            FuzzOp::ConcurrentDualS3 {
                pair,
                policy,
                pick_seed: rng.next_u64(),
            }
        };
        ops.push(op);
    }
    HistoryPlan {
        seed,
        format_version,
        has_nested,
        backend,
        ops,
    }
}

fn initial_columns(has_nested: bool) -> (Vec<GoldenCol>, Vec<IcebergField>, i32) {
    let mut gcols = vec![
        GoldenCol {
            field_id: 1,
            name: "id".to_owned(),
            kind: ColKind::Id,
            required: true,
        },
        GoldenCol {
            field_id: 2,
            name: "val".to_owned(),
            kind: ColKind::Int32,
            required: false,
        },
        GoldenCol {
            field_id: 3,
            name: "flt".to_owned(),
            kind: ColKind::Float32,
            required: false,
        },
        GoldenCol {
            field_id: 4,
            name: "tag".to_owned(),
            kind: ColKind::Utf8,
            required: false,
        },
        GoldenCol {
            field_id: 5,
            name: "dt".to_owned(),
            kind: ColKind::Date32,
            required: false,
        },
        GoldenCol {
            field_id: 6,
            name: "ts".to_owned(),
            kind: ColKind::TimestampMicros,
            required: false,
        },
        GoldenCol {
            field_id: 7,
            name: "dec".to_owned(),
            kind: ColKind::Decimal9,
            required: false,
        },
    ];
    let mut ifields = vec![
        IcebergField {
            id: 1,
            name: "id".to_owned(),
            required: true,
            ty: "long".into(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        },
        IcebergField {
            id: 2,
            name: "val".to_owned(),
            required: false,
            ty: "int".into(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        },
        IcebergField {
            id: 3,
            name: "flt".to_owned(),
            required: false,
            ty: "float".into(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        },
        IcebergField {
            id: 4,
            name: "tag".to_owned(),
            required: false,
            ty: "string".into(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        },
        IcebergField {
            id: 5,
            name: "dt".to_owned(),
            required: false,
            ty: "date".into(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        },
        IcebergField {
            id: 6,
            name: "ts".to_owned(),
            required: false,
            ty: "timestamp".into(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        },
        IcebergField {
            id: 7,
            name: "dec".to_owned(),
            required: false,
            ty: "decimal(9, 2)".into(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        },
    ];
    let mut last_col_id = 7;
    if has_nested {
        gcols.push(GoldenCol {
            field_id: 8,
            name: "s".to_owned(),
            kind: ColKind::StructS,
            required: false,
        });
        gcols.push(GoldenCol {
            field_id: 15,
            name: "m".to_owned(),
            kind: ColKind::MapM,
            required: false,
        });
        gcols.push(GoldenCol {
            field_id: 18,
            name: "l".to_owned(),
            kind: ColKind::ListL,
            required: false,
        });
        // Non-alphabetical 2-level struct (`b` before `a`) + `required` child `a` + nested `inner`.
        ifields.push(IcebergField {
            id: 8,
            name: "s".to_owned(),
            required: false,
            ty: serde_json::from_value(serde_json::json!({
                "type": "struct",
                "fields": [
                    {"id": 9, "name": "b", "required": false, "type": "int"},
                    {"id": 10, "name": "a", "required": true, "type": "string"},
                    {"id": 11, "name": "extra", "required": false, "type": "string"},
                    {
                        "id": 12,
                        "name": "inner",
                        "required": false,
                        "type": {
                            "type": "struct",
                            "fields": [
                                {"id": 13, "name": "k", "required": false, "type": "int"},
                                {"id": 14, "name": "v", "required": false, "type": "string"}
                            ]
                        }
                    }
                ]
            }))
            .unwrap(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        });
        ifields.push(IcebergField {
            id: 15,
            name: "m".to_owned(),
            required: false,
            ty: serde_json::from_value(serde_json::json!({
                "type": "map",
                "key-id": 16,
                "key": "int",
                "value-id": 17,
                "value": "string",
                "value-required": false
            }))
            .unwrap(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        });
        ifields.push(IcebergField {
            id: 18,
            name: "l".to_owned(),
            required: false,
            ty: serde_json::from_value(serde_json::json!({
                "type": "list",
                "element-id": 19,
                "element": "int",
                "element-required": true
            }))
            .unwrap(),
            doc: None,
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        });
        last_col_id = 19;
    }
    (gcols, ifields, last_col_id)
}

fn build_initial_metadata_json(
    format_version: u8,
    location_uri: &str,
    fields: &[IcebergField],
    last_col_id: i32,
    table_uuid: &str,
) -> Vec<u8> {
    let ice_schema = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: 0,
        identifier_field_ids: Vec::new(),
        fields: fields.to_vec(),
    };
    let mut obj = serde_json::json!({
        "format-version": format_version,
        "table-uuid": table_uuid,
        "location": location_uri,
        "last-sequence-number": 0,
        "last-updated-ms": EPOCH_MS,
        "last-column-id": last_col_id,
        "current-schema-id": 0,
        "schemas": [ice_schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
    });
    if format_version >= 3 {
        obj["next-row-id"] = serde_json::json!(0);
    }
    serde_json::to_vec_pretty(&obj).unwrap()
}

fn gen_scalar(kind: ColKind, id: i64, rng: &mut SplitMix64) -> ScalarValue {
    match kind {
        ColKind::Id => ScalarValue::Int64(id),
        ColKind::Int32 => {
            if rng.below(5) == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((rng.below(40) as i32) - 10)
            }
        }
        ColKind::Int64 => {
            if rng.below(5) == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                let v = if rng.below(3) == 0 {
                    i64::from(i32::MAX) + 1 + rng.below(10_000) as i64
                } else {
                    (rng.below(40) as i64) - 10
                };
                ScalarValue::Int64(v)
            }
        }
        ColKind::Float32 => match rng.below(10) {
            0 | 1 => ScalarValue::Null(DataType::Float32),
            2 => ScalarValue::Float32(f32::NAN),
            3 => ScalarValue::Float32(-0.0),
            _ => {
                const VALS: [f32; 6] = [-4.5, -1.0, 0.0, 1.5, 3.25, 10.0];
                ScalarValue::Float32(VALS[rng.below(VALS.len() as u64) as usize])
            }
        },
        ColKind::Float64 => match rng.below(10) {
            0 | 1 => ScalarValue::Null(DataType::Float64),
            2 => ScalarValue::Float64(f64::NAN),
            3 => ScalarValue::Float64(-0.0),
            _ => {
                const VALS: [f64; 6] = [-4.5, -1.0, 0.0, 1.5, 3.25, 1e12 + 0.5];
                ScalarValue::Float64(VALS[rng.below(VALS.len() as u64) as usize])
            }
        },
        ColKind::Date32 => {
            if rng.below(5) == 0 {
                ScalarValue::Null(DataType::Date32)
            } else {
                // Pre-epoch negative dates, epoch, leap day, and post-2024 dates.
                const DAYS: [i32; 7] = [-366, -365, -31, -1, 0, 19_782, 20_814];
                ScalarValue::Date32(DAYS[rng.below(DAYS.len() as u64) as usize])
            }
        }
        ColKind::TimestampMicros => {
            if rng.below(5) == 0 {
                ScalarValue::Null(DataType::TimestampMicros)
            } else {
                // Pre-epoch negative timestamps (floor-div vs trunc-div edge cases!) + epoch +
                // modern.
                const TS: [i64; 7] = [
                    -86_400_000_001,
                    -3_600_000_001,
                    -1,
                    0,
                    3_600_000_000,
                    1_709_251_199_999_999,
                    1_798_761_599_999_999,
                ];
                ScalarValue::TimestampMicros(TS[rng.below(TS.len() as u64) as usize])
            }
        }
        ColKind::Decimal9 => {
            if rng.below(5) == 0 {
                ScalarValue::Null(DataType::Decimal(9, 2))
            } else {
                // `-999_999_801` floors to `-999_999_900` under `Truncate(100)`, exercising the
                // negative 9-digit boundary without hitting spec-defined Decimal(9,2) precision
                // overflow.
                const DECS: [i128; 7] = [-999_999_801, -10_001, -1, 0, 1, 123_456, 999_999_999];
                ScalarValue::Decimal128(DECS[rng.below(DECS.len() as u64) as usize], 9, 2)
            }
        }
        ColKind::Decimal18 => {
            if rng.below(5) == 0 {
                ScalarValue::Null(DataType::Decimal(18, 2))
            } else {
                const DECS: [i128; 7] = [
                    -99_999_999_999_999,
                    -10_001,
                    -1,
                    0,
                    1,
                    123_456,
                    99_999_999_999_999,
                ];
                ScalarValue::Decimal128(DECS[rng.below(DECS.len() as u64) as usize], 18, 2)
            }
        }
        ColKind::Utf8 => {
            if rng.below(5) == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                const TAGS: [&str; 7] = ["alpha", "beta", "gamma", "delta", "", "x_y", "日本語"];
                ScalarValue::Utf8(TAGS[rng.below(TAGS.len() as u64) as usize].into())
            }
        }
        ColKind::StructS => {
            if rng.below(4) == 0 {
                ScalarValue::Null(DataType::Variant)
            } else {
                const A_VALS: [&str; 4] = ["x", "y", "z", ""];
                let a = A_VALS[rng.below(A_VALS.len() as u64) as usize];
                let b_json = if rng.below(3) == 0 {
                    "null".to_owned()
                } else {
                    ((rng.below(10) as i32) - 2).to_string()
                };
                let extra_json = if rng.below(3) == 0 {
                    "null".to_owned()
                } else {
                    format!("\"pad_{}\"", rng.below(100))
                };
                let inner_json = if rng.below(3) == 0 {
                    "null".to_owned()
                } else {
                    let k = (rng.below(12) as i32) - 3;
                    let v_json = if rng.below(3) == 0 {
                        "null".to_owned()
                    } else {
                        format!("\"iv_{}\"", rng.below(5))
                    };
                    format!(r#"{{"k":{k},"v":{v_json}}}"#)
                };
                let json = format!(
                    r#"{{"a":"{a}","b":{b_json},"extra":{extra_json},"inner":{inner_json}}}"#
                );
                ScalarValue::Variant(parse_json(&json).unwrap())
            }
        }
        ColKind::MapM => {
            if rng.below(4) == 0 {
                ScalarValue::Null(DataType::Variant)
            } else {
                let k1 = (rng.below(5) as i32) + 1;
                let k2 = k1 + 1 + (rng.below(5) as i32);
                let json = match rng.below(3) {
                    0 => "{}".to_owned(),
                    1 => format!(r#"{{"{k1}":"v{k1}"}}"#),
                    _ => format!(r#"{{"{k1}":"v{k1}","{k2}":null}}"#),
                };
                ScalarValue::Variant(parse_json(&json).unwrap())
            }
        }
        ColKind::ListL => {
            if rng.below(4) == 0 {
                ScalarValue::Null(DataType::Variant)
            } else {
                let n = rng.below(4) as usize;
                let elems: Vec<String> =
                    (0..n).map(|_| (rng.below(20) as i32).to_string()).collect();
                let json = format!("[{}]", elems.join(","));
                ScalarValue::Variant(parse_json(&json).unwrap())
            }
        }
    }
}

/// Normalize scalar values into canonical strings so Variant object key order and float NaN
/// payloads compare deterministically across schema widening and Parquet round-trips.
fn canonical_scalar(v: &ScalarValue) -> String {
    match v {
        ScalarValue::Null(_) => "NULL".to_owned(),
        ScalarValue::Float32(x) if x.is_nan() => "F32(NaN)".to_owned(),
        ScalarValue::Float32(x) if *x == 0.0 => "F32(0.0)".to_owned(),
        ScalarValue::Float64(x) if x.is_nan() => "F64(NaN)".to_owned(),
        ScalarValue::Float64(x) if *x == 0.0 => "F64(0.0)".to_owned(),
        ScalarValue::Variant(var) => {
            let mut s = String::new();
            goose_ir::variant::write_variant_json(var.as_ref(), &mut s);
            serde_json::from_str::<serde_json::Value>(&s)
                .map(|j| j.to_string())
                .unwrap_or(s)
        }
        other => format!("{other:?}"),
    }
}

fn canonical_row(cols: &[ScalarValue]) -> Vec<String> {
    cols.iter().map(canonical_scalar).collect()
}

fn project_golden_row(schema: &[GoldenCol], row: &GoldenRow) -> Vec<ScalarValue> {
    schema
        .iter()
        .map(|c| match row.values.get(&c.field_id) {
            Some(v) => match (c.kind, v) {
                (ColKind::Int64, ScalarValue::Int32(n)) => ScalarValue::Int64(i64::from(*n)),
                (ColKind::Int64, ScalarValue::Null(DataType::Int32)) => {
                    ScalarValue::Null(DataType::Int64)
                }
                (ColKind::Float64, ScalarValue::Float32(f)) => ScalarValue::Float64(f64::from(*f)),
                (ColKind::Float64, ScalarValue::Null(DataType::Float32)) => {
                    ScalarValue::Null(DataType::Float64)
                }
                (ColKind::Decimal18, ScalarValue::Decimal128(n, _, s)) => {
                    ScalarValue::Decimal128(*n, 18, *s)
                }
                (ColKind::Decimal18, ScalarValue::Null(DataType::Decimal(_, _))) => {
                    ScalarValue::Null(DataType::Decimal(18, 2))
                }
                _ => v.clone(),
            },
            None => ScalarValue::Null(c.kind.ir_type()),
        })
        .collect()
}

fn rows_to_batch(
    schema: &[GoldenCol],
    rows: &[&GoldenRow],
    trailing_row_ids: Option<&[Option<i64>]>,
) -> RowVector {
    let mut fields: Vec<Field> = schema
        .iter()
        .map(|c| Field::new(&c.name, c.kind.ir_type(), !c.required))
        .collect();
    let mut cols: Vec<Vector> = schema
        .iter()
        .map(|c| {
            let vals: Vec<ScalarValue> = rows
                .iter()
                .map(|r| match r.values.get(&c.field_id) {
                    Some(v) => match (c.kind, v) {
                        (ColKind::Int64, ScalarValue::Int32(n)) => {
                            ScalarValue::Int64(i64::from(*n))
                        }
                        (ColKind::Int64, ScalarValue::Null(DataType::Int32)) => {
                            ScalarValue::Null(DataType::Int64)
                        }
                        (ColKind::Float64, ScalarValue::Float32(f)) => {
                            ScalarValue::Float64(f64::from(*f))
                        }
                        (ColKind::Float64, ScalarValue::Null(DataType::Float32)) => {
                            ScalarValue::Null(DataType::Float64)
                        }
                        (ColKind::Decimal18, ScalarValue::Decimal128(n, _, s)) => {
                            ScalarValue::Decimal128(*n, 18, *s)
                        }
                        (ColKind::Decimal18, ScalarValue::Null(DataType::Decimal(_, _))) => {
                            ScalarValue::Null(DataType::Decimal(18, 2))
                        }
                        _ => v.clone(),
                    },
                    None => ScalarValue::Null(c.kind.ir_type()),
                })
                .collect();
            Vector::from_scalars(&c.kind.ir_type(), &vals).unwrap()
        })
        .collect();
    if let Some(rids) = trailing_row_ids {
        fields.push(Field::new("_row_id", DataType::Int64, true));
        let rid_vals: Vec<ScalarValue> = rids
            .iter()
            .map(|r| match r {
                Some(id) => ScalarValue::Int64(*id),
                None => ScalarValue::Null(DataType::Int64),
            })
            .collect();
        cols.push(Vector::from_scalars(&DataType::Int64, &rid_vals).unwrap());
    }
    RowVector::new(Arc::new(Schema::new(fields)), cols).unwrap()
}

struct Env {
    _local_dir: TestDir,
    world: Option<Arc<World>>,
    location: String,
    operator_creds: StorageCredentials,
    actor_creds: StorageCredentials,
    actor1_creds: StorageCredentials,
    backend: BackendMode,
}

impl Env {
    fn new(plan: &HistoryPlan) -> (Self, GoldenState) {
        let local_dir = TestDir::new(&format!("lin_ice_{}", plan.seed));
        let table_uuid = format!("00000000-0000-4000-8000-{:012x}", plan.seed);
        let (gcols, ifields, last_col_id) = initial_columns(plan.has_nested);
        let (world, location, operator_creds, actor_creds, actor1_creds) = match plan.backend {
            BackendMode::Local => {
                let table_dir = local_dir.path().join("tbl");
                std::fs::create_dir_all(table_dir.join("metadata")).unwrap();
                let uri = path_to_file_uri(&table_dir).unwrap();
                let meta_bytes = build_initial_metadata_json(
                    plan.format_version,
                    &uri,
                    &ifields,
                    last_col_id,
                    &table_uuid,
                );
                std::fs::write(table_dir.join("metadata/v1.metadata.json"), meta_bytes).unwrap();
                std::fs::write(table_dir.join("metadata/version-hint.text"), "1").unwrap();
                (
                    None,
                    table_dir.to_string_lossy().into_owned(),
                    StorageCredentials::default(),
                    StorageCredentials::default(),
                    StorageCredentials::default(),
                )
            }
            BackendMode::SimulatedS3 { fault_budget } => {
                let world = World::start(plan.seed, Faults::Seeded(fault_budget));
                let rel = format!("warehouse/ns/lin_{}", plan.seed);
                let uri = format!("s3://{BUCKET}/{rel}");
                let meta_bytes = build_initial_metadata_json(
                    plan.format_version,
                    &uri,
                    &ifields,
                    last_col_id,
                    &table_uuid,
                );
                world.seed_object(
                    &format!("{rel}/metadata/v1.metadata.json"),
                    meta_bytes,
                    EPOCH_MS,
                );
                world.seed_object(
                    &format!("{rel}/metadata/version-hint.text"),
                    b"1".to_vec(),
                    EPOCH_MS,
                );
                let op_creds = world.credentials(None);
                let act0_creds = world.credentials(Some(0));
                let act1_creds = world.credentials(Some(1));
                (Some(world), uri, op_creds, act0_creds, act1_creds)
            }
        };
        let state = GoldenState {
            format_version: plan.format_version,
            table_uuid,
            schema: gcols,
            partitions: Vec::new(),
            current_schema_id: 0,
            next_field_id: last_col_id + 1,
            live_rows: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            snapshot_order: Vec::new(),
            current_snapshot_id: None,
            last_sequence_number: 0,
            min_next_row_id: 0,
            seen_row_ids: BTreeSet::new(),
            next_logical_id: 1,
            dropped_names: Vec::new(),
            clones: Vec::new(),
        };
        (
            Self {
                _local_dir: local_dir,
                world,
                location,
                operator_creds,
                actor_creds,
                actor1_creds,
                backend: plan.backend,
            },
            state,
        )
    }

    fn close(mut self) {
        if let Some(world) = self.world.take() {
            world.close();
        }
    }

    fn run_actor<T: Send>(&self, f: impl FnOnce() -> T + Send) -> T {
        if let Some(world) = &self.world {
            let mut results = world.run(vec![Box::new(f)]);
            results.pop().unwrap()
        } else {
            f()
        }
    }

    fn run_operator<T>(&self, f: impl FnOnce() -> T) -> T {
        if let Some(world) = &self.world {
            world.operate(f)
        } else {
            f()
        }
    }

    fn load_metadata(&self) -> IcebergTableMetadata {
        self.run_operator(|| {
            if matches!(self.backend, BackendMode::Local) {
                IcebergTableMetadata::load_from_table_dir(Path::new(&self.location)).unwrap()
            } else {
                let store =
                    OpenDalObjectStore::from_uri(&self.location, self.operator_creds.clone())
                        .unwrap();
                find_latest_metadata_location_in_store(&store, &self.location)
                    .unwrap()
                    .expect("metadata must exist")
                    .2
            }
        })
    }

    fn open_source(&self, selector: IcebergSnapshotSelector) -> IcebergTableSource {
        self.run_operator(|| {
            IcebergTableSource::open_location_at(
                "lin",
                &self.location,
                selector,
                self.operator_creds.clone(),
            )
            .unwrap()
        })
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        if let Some(world) = self.world.take() {
            world.close();
        }
    }
}

struct ScannedRow {
    id: i64,
    cols: Vec<ScalarValue>,
    file_path: Option<String>,
    pos: Option<u64>,
    row_id: Option<i64>,
}

fn scan_with_locators(src: IcebergTableSource) -> Vec<ScannedRow> {
    let user_width = src.schema().len();
    let located = src
        .with_row_locator_and_lineage_columns("__lin_file", "__lin_pos", "__lin_row_id")
        .unwrap();
    let (morsels, _) = located
        .plan_morsels(ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let mut rows = Vec::new();
    for m in morsels {
        for b in located.read_morsel(&m, 64).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                let cols: Vec<ScalarValue> =
                    (0..user_width).map(|i| c.column(i).get_scalar(r)).collect();
                let ScalarValue::Int64(id) = cols[0] else {
                    panic!("column 0 must be Int64 id, got {:?}", cols[0]);
                };
                let file_path = match c.column(user_width).get_scalar(r) {
                    ScalarValue::Utf8(s) => Some(s),
                    other => panic!("unexpected locator file {other:?}"),
                };
                let pos = match c.column(user_width + 1).get_scalar(r) {
                    ScalarValue::Int64(p) => Some(p as u64),
                    other => panic!("unexpected locator pos {other:?}"),
                };
                let row_id = match c.column(user_width + 2).get_scalar(r) {
                    ScalarValue::Int64(rid) => Some(rid),
                    ScalarValue::Null(_) => None,
                    other => panic!("unexpected row_id {other:?}"),
                };
                rows.push(ScannedRow {
                    id,
                    cols,
                    file_path,
                    pos,
                    row_id,
                });
            }
        }
    }
    rows.sort_by_key(|r| r.id);
    rows
}

fn scan_plain(src: &dyn TableSource) -> Vec<Vec<ScalarValue>> {
    let (morsels, _) = src
        .plan_morsels(ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let mut rows: Vec<Vec<ScalarValue>> = Vec::new();
    for m in morsels {
        for b in src.read_morsel(&m, 64).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                rows.push(
                    (0..c.columns.len())
                        .map(|i| c.column(i).get_scalar(r))
                        .collect(),
                );
            }
        }
    }
    rows.sort_by_key(|r| match r.first() {
        Some(ScalarValue::Int64(id)) => *id,
        _ => i64::MIN,
    });
    rows
}

fn assert_rows_match(
    ctx: &str,
    schema: &[GoldenCol],
    expected: &BTreeMap<i64, GoldenRow>,
    actual: &[Vec<ScalarValue>],
) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "{ctx}: row count mismatch: actual={} expected={}\nactual={actual:?}\nexpected_ids={:?}",
        actual.len(),
        expected.len(),
        expected.keys().collect::<Vec<_>>()
    );
    for (act, (exp_id, exp_row)) in actual.iter().zip(expected.iter()) {
        let exp_cols = project_golden_row(schema, exp_row);
        assert_eq!(
            act.len(),
            exp_cols.len(),
            "{ctx}: width mismatch on id={exp_id}: actual={} expected={}",
            act.len(),
            exp_cols.len()
        );
        for (col_idx, (a, e)) in act.iter().zip(exp_cols.iter()).enumerate() {
            assert_eq!(
                canonical_scalar(a),
                canonical_scalar(e),
                "{ctx}: value mismatch on id={exp_id} col='{}' (field_id={}): actual={a:?} expected={e:?}",
                schema[col_idx].name,
                schema[col_idx].field_id
            );
        }
    }
}

fn rows_match_bool(
    schema: &[GoldenCol],
    expected: &BTreeMap<i64, GoldenRow>,
    actual: &[Vec<ScalarValue>],
) -> bool {
    if actual.len() != expected.len() {
        return false;
    }
    for (act, (_, exp_row)) in actual.iter().zip(expected.iter()) {
        let exp_cols = project_golden_row(schema, exp_row);
        if act.len() != exp_cols.len() {
            return false;
        }
        for (a, e) in act.iter().zip(exp_cols.iter()) {
            if canonical_scalar(a) != canonical_scalar(e) {
                return false;
            }
        }
    }
    true
}

fn verify_manifest_invariants(env: &Env, meta: &IcebergTableMetadata, ctx: &str) {
    let snap_by_id: BTreeMap<i64, &goose_lakehouse::iceberg::metadata::IcebergSnapshot> =
        meta.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    let mut prev_seq = 0u64;
    for snap in &meta.snapshots {
        assert!(
            snap.sequence_number > prev_seq,
            "{ctx}: non-monotonic snapshot sequence {} <= {}",
            snap.sequence_number,
            prev_seq
        );
        if let Some(pid) = snap.parent_snapshot_id
            && let Some(parent) = snap_by_id.get(&pid)
        {
            assert!(
                parent.sequence_number < snap.sequence_number,
                "{ctx}: parent snapshot {pid} has sequence {} >= child {}",
                parent.sequence_number,
                snap.sequence_number
            );
        }
        prev_seq = snap.sequence_number;
    }
    if let Some(cur) = meta.current_snapshot_id {
        assert!(
            snap_by_id.contains_key(&cur),
            "{ctx}: current_snapshot_id {cur} missing from metadata.snapshots"
        );
    }
    assert_eq!(
        meta.last_sequence_number,
        i64::try_from(prev_seq).unwrap(),
        "{ctx}: last_sequence_number mismatch"
    );

    let Some(cur_snap_id) = meta.current_snapshot_id else {
        return;
    };
    let cur_snap = meta
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == cur_snap_id)
        .unwrap();
    let store: Arc<dyn goose_io::ObjectStore> = if matches!(env.backend, BackendMode::Local) {
        Arc::new(goose_io::LocalFileStore::with_policy(
            goose_io::LocalPathPolicy::Unrestricted,
        ))
    } else {
        env.run_operator(|| {
            Arc::new(
                OpenDalObjectStore::from_uri(&env.location, env.operator_creds.clone()).unwrap(),
            )
        })
    };
    let manifests = env
        .run_operator(|| read_manifest_list_from_store(&store, &cur_snap.manifest_list).unwrap());
    for m in &manifests {
        let entries =
            env.run_operator(|| read_manifest_file_from_store(&store, &m.manifest_path).unwrap());
        for e in &entries {
            assert!(
                e.data_file.record_count >= 0,
                "{ctx}: negative record_count in {}",
                e.data_file.file_path
            );
            for (fid, &vc) in &e.data_file.value_counts {
                assert!(vc >= 0, "{ctx}: negative value_count for field {fid}");
                if let Some(&nc) = e.data_file.null_value_counts.get(fid) {
                    assert!(
                        nc >= 0 && nc <= vc,
                        "{ctx}: invalid null_value_count {nc} > value_count {vc} for field {fid}"
                    );
                }
            }
            if meta.format_version >= 3
                && m.content == 0
                && e.status != 2
                && let Some(frid) = e.first_row_id
            {
                assert!(
                    frid >= 0,
                    "{ctx}: negative entry first_row_id {frid} in {}",
                    e.data_file.file_path
                );
            }
        }
    }
}

fn scan_ids_with_filter(
    env: &Env,
    src: &IcebergTableSource,
    filter: &Expr,
    ctx: &str,
) -> BTreeSet<i64> {
    let (morsels, _) = env.run_operator(|| {
        src.plan_morsels(ScanPlanRequest::new(None, std::slice::from_ref(filter), 16))
            .unwrap()
    });
    let mut got_ids = BTreeSet::new();
    for m in morsels {
        let batches = env.run_operator(|| src.read_morsel(&m, 16).unwrap());
        for b in batches {
            let c = b.compact();
            for r in 0..c.num_rows {
                let ScalarValue::Int64(id) = c.column(0).get_scalar(r) else {
                    panic!("{ctx}: expected Int64 id");
                };
                got_ids.insert(id);
            }
        }
    }
    got_ids
}

fn verify_filters_and_leaf_pruning(
    env: &Env,
    state: &GoldenState,
    rng: &mut SplitMix64,
    ctx: &str,
) {
    if state.live_rows.is_empty() {
        return;
    }
    let src = env.open_source(IcebergSnapshotSelector::Current);
    let ids: Vec<i64> = state.live_rows.keys().copied().collect();
    let pivot = ids[rng.below(ids.len() as u64) as usize];

    // 1. Numeric range & equality filters on `id` (`id >= pivot` and `id = pivot`) — 0 false
    //    negatives!
    let got_gte = scan_ids_with_filter(env, &src, &col("id").gte(lit(pivot)), ctx);
    for &id in &ids {
        if id >= pivot {
            assert!(
                got_gte.contains(&id),
                "{ctx}: filter pushdown `id >= {pivot}` wrongly pruned live row id={id}!"
            );
        }
    }
    let got_eq = scan_ids_with_filter(env, &src, &col("id").eq(lit(pivot)), ctx);
    assert!(
        got_eq.contains(&pivot),
        "{ctx}: filter pushdown `id = {pivot}` wrongly pruned live row id={pivot}!"
    );

    // 2. Integer column (possibly widened Int32 -> Int64 & bucket-partitioned): range (`>=`, `<=`),
    //    equality (`=`), `IS NULL`, `IS NOT NULL`.
    if let Some((col_idx, gcol)) = state
        .schema
        .iter()
        .enumerate()
        .find(|(_, c)| matches!(c.kind, ColKind::Int32 | ColKind::Int64))
    {
        for want_null in [true, false] {
            let expr = if want_null {
                Expr::IsNull(Box::new(col(&gcol.name)))
            } else {
                Expr::IsNotNull(Box::new(col(&gcol.name)))
            };
            let got = scan_ids_with_filter(env, &src, &expr, ctx);
            for (&id, row) in &state.live_rows {
                let proj = project_golden_row(&state.schema, row);
                if proj[col_idx].is_null() == want_null {
                    assert!(
                        got.contains(&id),
                        "{ctx}: filter `{}` IS {}NULL wrongly pruned live row id={id}!",
                        gcol.name,
                        if want_null { "" } else { "NOT " }
                    );
                }
            }
        }
        // Pick an observed non-null value as pivot for `>=`, `<=`, `=` across pre/post-widening
        // files.
        let non_null_vals: Vec<ScalarValue> = state
            .live_rows
            .values()
            .filter_map(|r| {
                let v = project_golden_row(&state.schema, r)[col_idx].clone();
                (!v.is_null()).then_some(v)
            })
            .collect();
        if let Some(vpivot) =
            non_null_vals.get(rng.below(non_null_vals.len().max(1) as u64) as usize)
        {
            let pivot_i64 = match vpivot {
                ScalarValue::Int32(n) => i64::from(*n),
                ScalarValue::Int64(n) => *n,
                _ => unreachable!(),
            };
            let lit_v = Expr::Literal(vpivot.clone());
            let got_ge = scan_ids_with_filter(env, &src, &col(&gcol.name).gte(lit_v.clone()), ctx);
            let got_le = scan_ids_with_filter(env, &src, &col(&gcol.name).lte(lit_v.clone()), ctx);
            let got_eq = scan_ids_with_filter(env, &src, &col(&gcol.name).eq(lit_v), ctx);
            for (&id, row) in &state.live_rows {
                let val_opt = match project_golden_row(&state.schema, row)[col_idx] {
                    ScalarValue::Int32(n) => Some(i64::from(n)),
                    ScalarValue::Int64(n) => Some(n),
                    _ => None,
                };
                if let Some(v) = val_opt {
                    if v >= pivot_i64 {
                        assert!(
                            got_ge.contains(&id),
                            "{ctx}: filter `{} >= {pivot_i64}` wrongly pruned id={id} (val={v})!",
                            gcol.name
                        );
                    }
                    if v <= pivot_i64 {
                        assert!(
                            got_le.contains(&id),
                            "{ctx}: filter `{} <= {pivot_i64}` wrongly pruned id={id} (val={v})!",
                            gcol.name
                        );
                    }
                    if v == pivot_i64 {
                        assert!(
                            got_eq.contains(&id),
                            "{ctx}: filter `{} = {pivot_i64}` wrongly pruned id={id} (val={v})!",
                            gcol.name
                        );
                    }
                }
            }
        }
    }

    // 3. Float column (possibly widened Float32 -> Float64 & containing NaN / -0.0): `IS NULL` /
    //    `IS NOT NULL` (NaN is NOT NULL!) and finite range `>=` / `<=`.
    if let Some((col_idx, gcol)) = state
        .schema
        .iter()
        .enumerate()
        .find(|(_, c)| matches!(c.kind, ColKind::Float32 | ColKind::Float64))
    {
        for want_null in [true, false] {
            let expr = if want_null {
                Expr::IsNull(Box::new(col(&gcol.name)))
            } else {
                Expr::IsNotNull(Box::new(col(&gcol.name)))
            };
            let got = scan_ids_with_filter(env, &src, &expr, ctx);
            for (&id, row) in &state.live_rows {
                let proj = project_golden_row(&state.schema, row);
                if proj[col_idx].is_null() == want_null {
                    assert!(
                        got.contains(&id),
                        "{ctx}: float filter `{}` IS {}NULL wrongly pruned id={id} (val={:?})!",
                        gcol.name,
                        if want_null { "" } else { "NOT " },
                        proj[col_idx]
                    );
                }
            }
        }
        let finite_pivot = match gcol.kind {
            ColKind::Float32 => ScalarValue::Float32(0.0),
            ColKind::Float64 => ScalarValue::Float64(0.0),
            _ => unreachable!(),
        };
        let got_ge = scan_ids_with_filter(
            env,
            &src,
            &col(&gcol.name).gte(Expr::Literal(finite_pivot)),
            ctx,
        );
        for (&id, row) in &state.live_rows {
            let f_opt = match project_golden_row(&state.schema, row)[col_idx] {
                ScalarValue::Float32(x) if !x.is_nan() => Some(f64::from(x)),
                ScalarValue::Float64(x) if !x.is_nan() => Some(x),
                _ => None,
            };
            if let Some(f) = f_opt
                && f >= 0.0
            {
                assert!(
                    got_ge.contains(&id),
                    "{ctx}: float filter `{} >= 0.0` wrongly pruned id={id} (val={f})!",
                    gcol.name
                );
            }
        }
    }

    // 4. Utf8 column (possibly Identity/Truncate partitioned, renamed, or dropped+re-added):
    //    equality (`=`), range (`>=`), `IS NULL`, `IS NOT NULL`.
    if let Some((col_idx, gcol)) = state
        .schema
        .iter()
        .enumerate()
        .find(|(_, c)| c.kind == ColKind::Utf8)
    {
        let non_null_strs: Vec<String> = state
            .live_rows
            .values()
            .filter_map(|r| match &project_golden_row(&state.schema, r)[col_idx] {
                ScalarValue::Utf8(s) => Some(s.clone()),
                _ => None,
            })
            .collect();
        if let Some(target_s) =
            non_null_strs.get(rng.below(non_null_strs.len().max(1) as u64) as usize)
        {
            let got_eq =
                scan_ids_with_filter(env, &src, &col(&gcol.name).eq(lit(target_s.as_str())), ctx);
            let got_ge =
                scan_ids_with_filter(env, &src, &col(&gcol.name).gte(lit(target_s.as_str())), ctx);
            for (&id, row) in &state.live_rows {
                if let ScalarValue::Utf8(ref s) = project_golden_row(&state.schema, row)[col_idx] {
                    if s == target_s {
                        assert!(
                            got_eq.contains(&id),
                            "{ctx}: utf8 filter `{} = {target_s:?}` wrongly pruned id={id}!",
                            gcol.name
                        );
                    }
                    if s >= target_s {
                        assert!(
                            got_ge.contains(&id),
                            "{ctx}: utf8 filter `{} >= {target_s:?}` wrongly pruned id={id} (s={s:?})!",
                            gcol.name
                        );
                    }
                }
            }
        }
    }

    // 4b. Date32 / TimestampMicros / Decimal (with pre-epoch negative dates/timestamps,
    //     Year/Month/Day/Hour/Truncate/Bucket partition pruning, and Decimal(9,2)->(18,2)
    // widening).
    for (col_idx, gcol) in state.schema.iter().enumerate() {
        if !matches!(
            gcol.kind,
            ColKind::Date32 | ColKind::TimestampMicros | ColKind::Decimal9 | ColKind::Decimal18
        ) {
            continue;
        }
        let non_null: Vec<ScalarValue> = state
            .live_rows
            .values()
            .filter_map(|r| {
                let v = project_golden_row(&state.schema, r)[col_idx].clone();
                (!v.is_null()).then_some(v)
            })
            .collect();
        let Some(pivot_v) = non_null.get(rng.below(non_null.len().max(1) as u64) as usize) else {
            continue;
        };
        let lit_v = Expr::Literal(pivot_v.clone());
        let got_ge = scan_ids_with_filter(env, &src, &col(&gcol.name).gte(lit_v.clone()), ctx);
        let got_le = scan_ids_with_filter(env, &src, &col(&gcol.name).lte(lit_v.clone()), ctx);
        let got_eq = scan_ids_with_filter(env, &src, &col(&gcol.name).eq(lit_v), ctx);
        let ord_key = |v: &ScalarValue| -> Option<i128> {
            match v {
                ScalarValue::Date32(d) => Some(i128::from(*d)),
                ScalarValue::TimestampMicros(t) => Some(i128::from(*t)),
                ScalarValue::Decimal128(n, _, _) => Some(*n),
                _ => None,
            }
        };
        let p_key = ord_key(pivot_v).unwrap();
        for (&id, row) in &state.live_rows {
            if let Some(k) = ord_key(&project_golden_row(&state.schema, row)[col_idx]) {
                if k >= p_key {
                    assert!(
                        got_ge.contains(&id),
                        "{ctx}: temporal/decimal filter `{} >= {pivot_v:?}` wrongly pruned id={id} (k={k})!",
                        gcol.name
                    );
                }
                if k <= p_key {
                    assert!(
                        got_le.contains(&id),
                        "{ctx}: temporal/decimal filter `{} <= {pivot_v:?}` wrongly pruned id={id} (k={k})!",
                        gcol.name
                    );
                }
                if k == p_key {
                    assert!(
                        got_eq.contains(&id),
                        "{ctx}: temporal/decimal filter `{} = {pivot_v:?}` wrongly pruned id={id}!",
                        gcol.name
                    );
                }
            }
        }
    }

    // 4c. Check the LAST column (often newly added or dropped+re-added with reused name!)
    //     for `IS NULL` / `IS NOT NULL` pruning across pre-add / post-add files.
    if state.schema.len() > 1 {
        let last_idx = state.schema.len() - 1;
        let last_col = &state.schema[last_idx];
        for want_null in [true, false] {
            let expr = if want_null {
                Expr::IsNull(Box::new(col(&last_col.name)))
            } else {
                Expr::IsNotNull(Box::new(col(&last_col.name)))
            };
            let got = scan_ids_with_filter(env, &src, &expr, ctx);
            for (&id, row) in &state.live_rows {
                let is_null = project_golden_row(&state.schema, row)[last_idx].is_null();
                if is_null == want_null {
                    assert!(
                        got.contains(&id),
                        "{ctx}: tail-column `{}` (fid={}) IS {}NULL wrongly pruned id={id}!",
                        last_col.name,
                        last_col.field_id,
                        if want_null { "" } else { "NOT " }
                    );
                }
            }
        }

        // 4d. Reversed/shuffled projection `[last_idx, 0]` exact parity + empty projection
        // (`COUNT(*)`).
        let rev_proj = [last_idx, 0usize];
        let (rev_morsels, _) = env.run_operator(|| {
            src.plan_morsels(ScanPlanRequest::new(Some(&rev_proj), &[], 16))
                .unwrap()
        });
        let mut rev_map: BTreeMap<i64, ScalarValue> = BTreeMap::new();
        for m in rev_morsels {
            for b in env.run_operator(|| src.read_morsel(&m, 16).unwrap()) {
                let c = b.compact();
                for r in 0..c.num_rows {
                    let ScalarValue::Int64(id) = c.column(1).get_scalar(r) else {
                        panic!("{ctx}: reversed projection col 1 must be Int64 id");
                    };
                    rev_map.insert(id, c.column(0).get_scalar(r));
                }
            }
        }
        assert_eq!(
            rev_map.len(),
            state.live_rows.len(),
            "{ctx}: reversed projection row count mismatch"
        );
        for (&id, row) in &state.live_rows {
            let exp = &project_golden_row(&state.schema, row)[last_idx];
            let got = rev_map.get(&id).expect("id present in reversed projection");
            assert_eq!(
                canonical_scalar(got),
                canonical_scalar(exp),
                "{ctx}: reversed projection mismatch on id={id} col='{}'",
                last_col.name
            );
        }

        let (empty_morsels, _) = env.run_operator(|| {
            src.plan_morsels(ScanPlanRequest::new(Some(&[]), &[], 16))
                .unwrap()
        });
        let mut empty_count = 0usize;
        for m in empty_morsels {
            for b in env.run_operator(|| src.read_morsel(&m, 16).unwrap()) {
                empty_count += b.compact().num_rows;
            }
        }
        assert_eq!(
            empty_count,
            state.live_rows.len(),
            "{ctx}: empty projection (COUNT(*)) row count mismatch ({empty_count} vs {})",
            state.live_rows.len()
        );

        // 4e. Composite boolean filter pushdown (`AND`, `OR`, `NOT`) across evolved/partitioned
        // columns.
        if let Some((v_idx, v_col)) = state
            .schema
            .iter()
            .enumerate()
            .find(|(_, c)| matches!(c.kind, ColKind::Int32 | ColKind::Int64))
        {
            let zero_lit = match v_col.kind {
                ColKind::Int32 => Expr::Literal(ScalarValue::Int32(0)),
                ColKind::Int64 => Expr::Literal(ScalarValue::Int64(0)),
                _ => unreachable!(),
            };
            // `(val >= 0) AND (id >= pivot)`
            let and_expr = col(&v_col.name)
                .gte(zero_lit.clone())
                .and(col("id").gte(lit(pivot)));
            let got_and = scan_ids_with_filter(env, &src, &and_expr, ctx);
            // `(val = 0) OR (val IS NULL)`
            let or_expr = col(&v_col.name)
                .eq(zero_lit)
                .or(Expr::IsNull(Box::new(col(&v_col.name))));
            let got_or = scan_ids_with_filter(env, &src, &or_expr, ctx);
            for (&id, row) in &state.live_rows {
                let v = &project_golden_row(&state.schema, row)[v_idx];
                let v_num = match v {
                    ScalarValue::Int32(n) => Some(i64::from(*n)),
                    ScalarValue::Int64(n) => Some(*n),
                    _ => None,
                };
                if id >= pivot && v_num.is_some_and(|n| n >= 0) {
                    assert!(
                        got_and.contains(&id),
                        "{ctx}: composite AND filter `({} >= 0) AND (id >= {pivot})` wrongly pruned id={id}!",
                        v_col.name
                    );
                }
                if v.is_null() || v_num == Some(0) {
                    assert!(
                        got_or.contains(&id),
                        "{ctx}: composite OR filter `({} = 0) OR ({} IS NULL)` wrongly pruned id={id}!",
                        v_col.name,
                        v_col.name
                    );
                }
            }
        }
        if let Some((t_idx, t_col)) = state
            .schema
            .iter()
            .enumerate()
            .find(|(_, c)| c.kind == ColKind::Utf8)
        {
            let not_expr = Expr::UnaryExpr {
                op: goose_ir::UnaryOp::Not,
                expr: Box::new(col(&t_col.name).eq(lit("alpha"))),
                data_type: DataType::Boolean,
            };
            let got_not = scan_ids_with_filter(env, &src, &not_expr, ctx);
            for (&id, row) in &state.live_rows {
                if let ScalarValue::Utf8(ref s) = project_golden_row(&state.schema, row)[t_idx]
                    && s != "alpha"
                {
                    assert!(
                        got_not.contains(&id),
                        "{ctx}: composite NOT filter `NOT ({} = 'alpha')` wrongly pruned id={id} (s={s:?})!",
                        t_col.name
                    );
                }
            }
        }
    }

    // 5. Nested 2-level struct filter + `with_variant_paths` leaf projection (`["b"]` & `["inner",
    //    "k"]`)!
    if let Some((s_idx, s_col)) = state
        .schema
        .iter()
        .enumerate()
        .find(|(_, c)| c.kind == ColKind::StructS)
    {
        let filter = Expr::ScalarFunction {
            func: ScalarFunc::VariantGetFieldStr,
            args: vec![col(&s_col.name), lit("a")],
            data_type: DataType::Utf8,
        }
        .eq(lit("x"));
        let projection = [0usize, s_idx];
        let (mut morsels, _) = env.run_operator(|| {
            src.plan_morsels(ScanPlanRequest::new(
                Some(&projection),
                std::slice::from_ref(&filter),
                16,
            ))
            .unwrap()
        });
        let leaf_hints: [(usize, Arc<[Vec<String>]>); 1] = [(
            1,
            Arc::from([
                vec!["b".to_owned()],
                vec!["inner".to_owned(), "k".to_owned()],
            ]),
        )];
        for m in &mut morsels {
            if let IoMorsel::Custom(split) = m
                && let Some(updated) = split.with_variant_paths(&leaf_hints)
            {
                *split = updated;
            }
        }
        let mut got_map: BTreeMap<i64, ScalarValue> = BTreeMap::new();
        for m in morsels {
            let batches = env.run_operator(|| src.read_morsel(&m, 16).unwrap());
            for b in batches {
                let c = b.compact();
                for r in 0..c.num_rows {
                    let ScalarValue::Int64(id) = c.column(0).get_scalar(r) else {
                        panic!("{ctx}: expected Int64 id");
                    };
                    got_map.insert(id, c.column(1).get_scalar(r));
                }
            }
        }
        let variant_int = |v: VariantRef<'_>, k: &str| match v.get_field(k) {
            Some(VariantRef::Int(n)) => Some(n),
            Some(VariantRef::UInt(n)) => i64::try_from(n).ok(),
            _ => None,
        };
        let variant_inner_k = |v: VariantRef<'_>| match v.get_field("inner") {
            Some(inner @ VariantRef::Object(_)) => variant_int(inner, "k"),
            _ => None,
        };
        for (&id, row) in &state.live_rows {
            let proj = project_golden_row(&state.schema, row);
            if let ScalarValue::Variant(ref v) = proj[s_idx]
                && matches!(v.as_ref().get_field("a"), Some(VariantRef::String("x")))
            {
                let got = got_map.get(&id).unwrap_or_else(|| {
                    panic!(
                        "{ctx}: nested filter `{}['a'] = 'x'` + leaf projection wrongly pruned id={id}!",
                        s_col.name
                    )
                });
                let ScalarValue::Variant(got_v) = got else {
                    panic!("{ctx}: expected Variant for id={id}, got {got:?}");
                };
                assert_eq!(
                    variant_int(got_v.as_ref(), "b"),
                    variant_int(v.as_ref(), "b"),
                    "{ctx}: leaf-projected {}['b'] mismatch on id={id}",
                    s_col.name
                );
                assert_eq!(
                    variant_inner_k(got_v.as_ref()),
                    variant_inner_k(v.as_ref()),
                    "{ctx}: 2-level leaf-projected {}['inner']['k'] mismatch on id={id}",
                    s_col.name
                );
            }
        }
    }
}

/// Verifies the exact algebraic Z-set incremental diff invariant:
/// `multiset(from_snap projected to cur_schema) + sum(weight * row in diff(from, cur)) ==
/// multiset(cur_snap)`.
fn verify_incremental_diff(
    env: &Env,
    meta: &IcebergTableMetadata,
    state: &GoldenState,
    rng: &mut SplitMix64,
    ctx: &str,
) {
    let Some(cur_snap) = state.current_snapshot_id else {
        return;
    };
    // Collect contiguously reachable ancestors from `cur_snap` (skipping across clone-tag GC gaps).
    let snap_by_id: BTreeMap<i64, &goose_lakehouse::iceberg::metadata::IcebergSnapshot> =
        meta.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    let mut reachable = Vec::new();
    let mut cursor = Some(cur_snap);
    while let Some(sid) = cursor {
        if !state.snapshots.contains_key(&sid) {
            break;
        }
        reachable.push(sid);
        cursor = snap_by_id
            .get(&sid)
            .and_then(|s| s.parent_snapshot_id)
            .filter(|pid| snap_by_id.contains_key(pid));
    }
    let from_snap = if reachable.is_empty() || rng.below(4) == 0 {
        None
    } else {
        let idx = rng.below(reachable.len() as u64) as usize;
        Some(reachable[idx])
    };
    // Test both `to_snapshot_id = None` (current table schema, including metadata-only ALTERs)
    // and explicit `Some(to_snap)` (pinned to that snapshot's own `schema_id`).
    let use_current_none = rng.below(2) == 0;
    let (to_snap_arg, target_schema, target_rows) = if use_current_none {
        (None, &state.schema, &state.live_rows)
    } else {
        (
            Some(cur_snap),
            &state.snapshots[&cur_snap].schema,
            &state.snapshots[&cur_snap].rows,
        )
    };
    let diff_src = env.run_operator(|| {
        IcebergDiffTableSource::open_location(
            "lin_diff",
            &env.location,
            from_snap,
            to_snap_arg,
            env.operator_creds.clone(),
        )
        .unwrap_or_else(|e| {
            panic!("{ctx}: IcebergDiffTableSource::open_location({from_snap:?} -> {to_snap_arg:?}) failed: {e}")
        })
    });
    let diff_rows = env.run_operator(|| scan_plain(&diff_src));
    let width = target_schema.len();

    let mut multiset: BTreeMap<Vec<String>, i64> = BTreeMap::new();
    if let Some(fid) = from_snap {
        let from_golden = &state.snapshots[&fid];
        for row in from_golden.rows.values() {
            let key = canonical_row(&project_golden_row(target_schema, row));
            *multiset.entry(key).or_insert(0) += 1;
        }
    }
    let mut pos_count = 0usize;
    for r in &diff_rows {
        assert_eq!(
            r.len(),
            width + 3,
            "{ctx}: diff width mismatch (got {}, expected {})",
            r.len(),
            width + 3
        );
        let ScalarValue::Int64(weight) = r[width + 2] else {
            panic!("{ctx}: unexpected _weight scalar {:?}", r[width + 2]);
        };
        assert!(
            weight == 1 || weight == -1,
            "{ctx}: invalid diff _weight={weight}"
        );
        if weight == 1 {
            pos_count += 1;
        }
        let key = canonical_row(&r[..width]);
        *multiset.entry(key).or_insert(0) += weight;
    }
    multiset.retain(|_, count| *count != 0);

    let mut expected: BTreeMap<Vec<String>, i64> = BTreeMap::new();
    for row in target_rows.values() {
        let key = canonical_row(&project_golden_row(target_schema, row));
        *expected.entry(key).or_insert(0) += 1;
    }
    assert_eq!(
        multiset,
        expected,
        "{ctx}: IcebergDiffTableSource({from_snap:?} -> {to_snap_arg:?}) Z-set mismatch!\nops={:?} is_pure_replace={}",
        diff_src.operations(),
        diff_src.is_pure_replace()
    );

    // Also verify `_weight = 1` virtual column filter pushdown on IcebergDiffTableSource.
    let w_filter = col("_weight").eq(lit(1i64));
    let (morsels, _) = env.run_operator(|| {
        diff_src
            .plan_morsels(ScanPlanRequest::new(
                None,
                std::slice::from_ref(&w_filter),
                32,
            ))
            .unwrap()
    });
    let mut filtered_pos = 0usize;
    for m in morsels {
        let batches = env.run_operator(|| diff_src.read_morsel(&m, 32).unwrap());
        for b in batches {
            let c = b.compact();
            for r in 0..c.num_rows {
                let ScalarValue::Int64(w) = c.column(width + 2).get_scalar(r) else {
                    panic!("{ctx}: unexpected _weight in filtered diff");
                };
                assert_eq!(
                    w, 1,
                    "{ctx}: `_weight = 1` filter pushdown leaked row with _weight={w}!"
                );
                filtered_pos += 1;
            }
        }
    }
    assert_eq!(
        filtered_pos, pos_count,
        "{ctx}: `_weight = 1` filter pushdown row count mismatch ({filtered_pos} vs {pos_count})"
    );
}

fn verify_metadata_tables(env: &Env, meta: &IcebergTableMetadata, state: &GoldenState, ctx: &str) {
    let src = env.open_source(IcebergSnapshotSelector::Current);
    let snaps_tbl = env.run_operator(|| {
        src.open_metadata_table("lin$snapshots", IcebergMetadataTable::Snapshots)
            .unwrap()
    });
    let snap_rows = env.run_operator(|| scan_plain(snaps_tbl.as_ref()));
    assert_eq!(
        snap_rows.len(),
        meta.snapshots.len(),
        "{ctx}: $snapshots row count mismatch"
    );

    let files_tbl = env.run_operator(|| {
        src.open_metadata_table("lin$files", IcebergMetadataTable::Files)
            .unwrap()
    });
    let file_rows = env.run_operator(|| scan_plain(files_tbl.as_ref()));
    // Column 0 is content (0 = data), column 5 is record_count.
    let mut data_record_sum = 0i64;
    for r in &file_rows {
        if let (ScalarValue::Int32(0), ScalarValue::Int64(rc)) = (&r[0], &r[5]) {
            data_record_sum += *rc;
        }
    }
    assert!(
        data_record_sum >= state.live_rows.len() as i64,
        "{ctx}: $files live data record_count sum ({data_record_sum}) < live_rows ({})",
        state.live_rows.len()
    );

    let parts_tbl = env.run_operator(|| {
        src.open_metadata_table("lin$partitions", IcebergMetadataTable::Partitions)
            .unwrap()
    });
    let _ = env.run_operator(|| scan_plain(parts_tbl.as_ref()));
}

fn verify_state_and_sync_lineage(
    env: &Env,
    state: &mut GoldenState,
    rng: &mut SplitMix64,
    ctx: &str,
) {
    let meta = env.load_metadata();
    assert_eq!(
        meta.current_schema_id, state.current_schema_id,
        "{ctx}: current_schema_id mismatch"
    );
    verify_manifest_invariants(env, &meta, ctx);
    if state.format_version >= 3 {
        let nr = meta.next_row_id.unwrap_or(0);
        assert!(
            nr >= state.min_next_row_id,
            "{ctx}: v3 next_row_id regressed from {} to {nr}",
            state.min_next_row_id
        );
        state.min_next_row_id = nr;
    }

    // Current snapshot full scan + v3 row lineage verification
    let src = env.open_source(IcebergSnapshotSelector::Current);
    let scanned = env.run_operator(move || scan_with_locators(src));
    let plain: Vec<Vec<ScalarValue>> = scanned.iter().map(|r| r.cols.clone()).collect();
    assert_rows_match(ctx, &state.schema, &state.live_rows, &plain);

    if state.format_version >= 3 {
        let mut cur_rids = BTreeSet::new();
        for sr in &scanned {
            let rid = sr
                .row_id
                .unwrap_or_else(|| panic!("{ctx}: v3 live row id={} has NULL _row_id!", sr.id));
            assert!(
                rid >= 0,
                "{ctx}: v3 live row id={} has negative _row_id={rid}",
                sr.id
            );
            assert!(
                cur_rids.insert(rid),
                "{ctx}: duplicate live v3 _row_id={rid} (on id={})",
                sr.id
            );
            let grow = state.live_rows.get_mut(&sr.id).unwrap();
            if let Some(prev_rid) = grow.row_id {
                assert_eq!(
                    rid, prev_rid,
                    "{ctx}: v3 _row_id drifted on surviving row id={}: expected {prev_rid}, got {rid}",
                    sr.id
                );
            } else {
                assert!(
                    state.seen_row_ids.insert(rid),
                    "{ctx}: newly inserted row id={} reused a previously assigned _row_id={rid}!",
                    sr.id
                );
                grow.row_id = Some(rid);
            }
        }
    }

    if let Some(snap_id) = meta.current_snapshot_id {
        state.current_snapshot_id = Some(snap_id);
        state.last_sequence_number = meta.last_sequence_number;
        let parent = meta
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == snap_id)
            .and_then(|s| s.parent_snapshot_id);
        if !state.snapshots.contains_key(&snap_id) {
            state.snapshot_order.push(snap_id);
            state.snapshots.insert(
                snap_id,
                GoldenSnapshot {
                    schema: state.schema.clone(),
                    rows: state.live_rows.clone(),
                    sequence_number: meta.last_sequence_number,
                    parent_snapshot_id: parent,
                },
            );
        }
    }

    // Filter pushdown & nested 2-level leaf pruning oracle
    verify_filters_and_leaf_pruning(env, state, rng, ctx);

    // Algebraic Z-set incremental diff oracle (`IcebergDiffTableSource`)
    verify_incremental_diff(env, &meta, state, rng, ctx);

    // Metadata tables oracle (`$snapshots`, `$files`, `$partitions`)
    if rng.below(3) == 0 {
        verify_metadata_tables(env, &meta, state, ctx);
    }

    // Historical time-travel oracle
    if !state.snapshots.is_empty() {
        let snap_ids: Vec<i64> = state.snapshots.keys().copied().collect();
        let pick = snap_ids[rng.below(snap_ids.len() as u64) as usize];
        let golden_snap = &state.snapshots[&pick];
        let meta_snap = meta
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == pick)
            .unwrap_or_else(|| panic!("{ctx}: historical snapshot {pick} vanished from metadata!"));
        assert_eq!(
            meta_snap.sequence_number,
            u64::try_from(golden_snap.sequence_number).unwrap(),
            "{ctx}: historical snapshot {pick} sequence_number mutated!"
        );
        assert_eq!(
            meta_snap.parent_snapshot_id, golden_snap.parent_snapshot_id,
            "{ctx}: historical snapshot {pick} parent_snapshot_id mutated!"
        );
        let tt_src = env.open_source(IcebergSnapshotSelector::SnapshotId(pick));
        let tt_rows = env.run_operator(|| scan_plain(&tt_src));
        assert_rows_match(
            &format!("{ctx} [time-travel snap={pick}]"),
            &golden_snap.schema,
            &golden_snap.rows,
            &tt_rows,
        );
    }
}

fn run_compaction_location(
    is_local: bool,
    loc: &str,
    creds: &StorageCredentials,
) -> exn::Result<bool, goose_io::IoError> {
    let config = DataCompactionConfig {
        force_rewrite_all: true,
        ..Default::default()
    };
    let plan = plan_data_compaction_location(loc, &config, creds)?;
    if plan.groups.is_empty() {
        return Ok(false);
    }
    let (_local_run, staging_dir, run_id) = if is_local {
        let run = CompactionRun::start(Path::new(&plan.table_dir), true)?
            .expect("exclusive local compaction lock should be available");
        let sdir = run.staging_dir().to_path_buf();
        let rid = run.run_id().to_owned();
        (Some(run), sdir, rid)
    } else {
        let rid = goose_io::new_run_id();
        let sdir = remote_compaction_staging_dir(&rid);
        (None, sdir, rid)
    };
    let outcomes: Result<Vec<_>, _> = plan
        .groups
        .iter()
        .map(|g| {
            execute_compaction_group_location(
                &CompactionGroupTask {
                    table_dir: plan.table_dir.clone(),
                    table_location: plan.table_location.clone(),
                    base_metadata_location: plan.base_metadata_location.clone(),
                    storage_credentials: Vec::new(),
                    base_snapshot_id: plan.base_snapshot_id,
                    group_id: g.group_id,
                    partition_spec_id: g.partition_spec_id,
                    input_file_paths: g.input_file_paths.clone(),
                    target_file_size_bytes: config.target_file_size_bytes,
                    sort_by: Vec::new(),
                    encoder: config.encoder.clone(),
                    staging_dir: staging_dir.clone(),
                    run_id: run_id.clone(),
                    worker_id: 0,
                },
                creds,
            )
        })
        .collect();
    let committed = outcomes.and_then(|outs| commit_data_compaction_location(&plan, outs, creds));
    if !is_local {
        goose_lakehouse::cleanup_staging_dir(&staging_dir);
        if committed.is_err() {
            cleanup_aborted_remote_compaction(loc, plan.base_snapshot_id, &run_id, creds);
        }
    }
    committed.map(|r| r.committed)
}

fn execute_plan(plan: &HistoryPlan) {
    let (env, mut state) = Env::new(plan);
    let mut verify_rng = SplitMix64::new(SplitMix64::mix(plan.seed ^ 0xA5A5_5A5A));

    for (step_idx, op) in plan.ops.iter().enumerate() {
        let ctx = format!(
            "seed={} v{} nested={} backend={:?} step={step_idx}/{}: {op:?}",
            plan.seed,
            plan.format_version,
            plan.has_nested,
            plan.backend,
            plan.ops.len()
        );
        let pre_state = state.clone();
        let pre_meta = env.load_metadata();

        match op {
            FuzzOp::Insert { count, rng_seed } => {
                let mut rng = SplitMix64::new(*rng_seed);
                let mut new_rows = Vec::with_capacity(*count);
                let mut next_id = state.next_logical_id;
                for _ in 0..*count {
                    let mut values = BTreeMap::new();
                    for c in &state.schema {
                        values.insert(c.field_id, gen_scalar(c.kind, next_id, &mut rng));
                    }
                    new_rows.push((
                        next_id,
                        GoldenRow {
                            values,
                            row_id: None,
                        },
                    ));
                    next_id += 1;
                }
                let refs: Vec<&GoldenRow> = new_rows.iter().map(|(_, r)| r).collect();
                let batch = rows_to_batch(&state.schema, &refs, None);
                let ir_schema = batch.schema.clone();
                let opts = state.sink_options(pre_meta.default_spec_id, false);
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env.run_actor(move || {
                    let meta =
                        DmlStagingMetadata::load_location(&loc, &creds, &WriteOriginWire::Adhoc)?;
                    let staged = stage_dml_batches_to_parquet(&meta, &[batch], &loc, &creds)?;
                    let (files, _guard) = staged.into_files_with_guard();
                    IcebergTableWriter::commit_parquet_files_location_with_options(
                        &loc,
                        &ir_schema,
                        &[],
                        &files,
                        SinkWriteMode::Append,
                        &opts,
                        &creds,
                    )
                });
                let mut post_state = pre_state.clone();
                post_state.next_logical_id = next_id;
                for (id, r) in new_rows {
                    post_state.live_rows.insert(id, r);
                }
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::Overwrite { count, rng_seed } => {
                let mut rng = SplitMix64::new(*rng_seed);
                let mut new_rows = Vec::with_capacity(*count);
                let mut next_id = state.next_logical_id;
                for _ in 0..*count {
                    let mut values = BTreeMap::new();
                    for c in &state.schema {
                        values.insert(c.field_id, gen_scalar(c.kind, next_id, &mut rng));
                    }
                    new_rows.push((
                        next_id,
                        GoldenRow {
                            values,
                            row_id: None,
                        },
                    ));
                    next_id += 1;
                }
                let refs: Vec<&GoldenRow> = new_rows.iter().map(|(_, r)| r).collect();
                let batch = rows_to_batch(&state.schema, &refs, None);
                let ir_schema = batch.schema.clone();
                // Bind table UUID + active spec_id so Overwrite preserves exact schema/partition
                // IDs.
                let opts = state.sink_options(pre_meta.default_spec_id, true);
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env.run_actor(move || {
                    let meta =
                        DmlStagingMetadata::load_location(&loc, &creds, &WriteOriginWire::Adhoc)?;
                    let staged = stage_dml_batches_to_parquet(&meta, &[batch], &loc, &creds)?;
                    let (files, _guard) = staged.into_files_with_guard();
                    IcebergTableWriter::commit_parquet_files_location_with_options(
                        &loc,
                        &ir_schema,
                        &[],
                        &files,
                        SinkWriteMode::Overwrite,
                        &opts,
                        &creds,
                    )
                });
                let mut post_state = pre_state.clone();
                post_state.next_logical_id = next_id;
                post_state.live_rows.clear();
                for (id, r) in new_rows {
                    post_state.live_rows.insert(id, r);
                }
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::InvalidInsert { kind } => {
                let mut bad_fields: Vec<Field> = state
                    .schema
                    .iter()
                    .map(|c| Field::new(&c.name, c.kind.ir_type(), true))
                    .collect();
                let mut rng = SplitMix64::new(plan.seed ^ (step_idx as u64 + 99));
                let bad_id = state.next_logical_id + 10_000;
                let mut col_vecs = Vec::with_capacity(state.schema.len());
                let mut injected = false;
                for (idx, c) in state.schema.iter().enumerate() {
                    let v = match (kind, c.kind) {
                        (InvalidKind::NullRequiredId, ColKind::Id) => {
                            injected = true;
                            ScalarValue::Null(DataType::Int64)
                        }
                        (InvalidKind::NullRequiredStructChild, ColKind::StructS) => {
                            injected = true;
                            ScalarValue::Variant(
                                parse_json(r#"{"b":1,"a":null,"extra":"x","inner":null}"#).unwrap(),
                            )
                        }
                        (InvalidKind::UnknownStructField, ColKind::StructS) => {
                            injected = true;
                            ScalarValue::Variant(
                                parse_json(
                                    r#"{"b":1,"a":"ok","extra":null,"inner":null,"bogus":99}"#,
                                )
                                .unwrap(),
                            )
                        }
                        (InvalidKind::DuplicateTypedMapKey, ColKind::MapM) => {
                            injected = true;
                            ScalarValue::Variant(parse_json(r#"{"01":"a","1":"b"}"#).unwrap())
                        }
                        _ => gen_scalar(c.kind, bad_id, &mut rng),
                    };
                    if !c.required {
                        bad_fields[idx].nullable = true;
                    }
                    col_vecs.push(Vector::from_scalars(&c.kind.ir_type(), &[v]).unwrap());
                }
                if injected {
                    let batch =
                        RowVector::new(Arc::new(Schema::new(bad_fields)), col_vecs).unwrap();
                    let opts = state.sink_options(pre_meta.default_spec_id, false);
                    let loc = env.location.clone();
                    let creds = env.operator_creds.clone();
                    let res = env.run_operator(|| {
                        let meta = DmlStagingMetadata::load_location(
                            &loc,
                            &creds,
                            &WriteOriginWire::Adhoc,
                        )?;
                        let staged = stage_dml_batches_to_parquet(&meta, &[batch], &loc, &creds)?;
                        let (files, _guard) = staged.into_files_with_guard();
                        IcebergTableWriter::commit_parquet_files_location_with_options(
                            &loc,
                            meta.schema(),
                            &[],
                            &files,
                            SinkWriteMode::Append,
                            &opts,
                            &creds,
                        )
                    });
                    let err = res.expect_err(&format!(
                        "{ctx}: invalid write ({kind:?}) unexpectedly succeeded!"
                    ));
                    assert_eq!(
                        err.code,
                        ErrorCode::InvalidSql,
                        "{ctx}: invalid write expected InvalidSql, got {err}"
                    );
                    let after_meta = env.load_metadata();
                    assert_eq!(
                        after_meta.current_snapshot_id, pre_meta.current_snapshot_id,
                        "{ctx}: failed invalid write mutated snapshot!"
                    );
                }
            }

            FuzzOp::Delete {
                pick_seed,
                max_rows,
                cow,
            } => {
                if state.live_rows.is_empty() {
                    continue;
                }
                let src = env.open_source(IcebergSnapshotSelector::Current);
                let Some(base_snap) = src.current_snapshot_id() else {
                    continue;
                };
                let base_schema_id = src.current_schema_id();
                let scanned = env.run_operator(move || scan_with_locators(src));
                let mut rng = SplitMix64::new(*pick_seed);
                let n = (*max_rows).min(scanned.len());
                let mut del_ids = BTreeSet::new();
                let mut del_pos: BTreeMap<String, Vec<u64>> = BTreeMap::new();
                for _ in 0..n {
                    let pick = &scanned[rng.below(scanned.len() as u64) as usize];
                    if del_ids.insert(pick.id) {
                        del_pos
                            .entry(pick.file_path.clone().unwrap())
                            .or_default()
                            .push(pick.pos.unwrap());
                    }
                }
                let mut req = IcebergDmlRequest::new(base_snap);
                req.base_schema_id = Some(base_schema_id);
                req.base_spec_id = Some(pre_meta.default_spec_id);
                req.deleted_positions = del_pos;
                req.policy = IcebergDmlPolicy {
                    cow_rewrite_ratio: cow.ratio(),
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env.run_actor(move || commit_iceberg_dml_location(&loc, req, &creds));
                let mut post_state = pre_state.clone();
                for id in del_ids {
                    post_state.live_rows.remove(&id);
                }
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::DeleteAll { cow } => {
                if state.live_rows.is_empty() {
                    continue;
                }
                let src = env.open_source(IcebergSnapshotSelector::Current);
                let Some(base_snap) = src.current_snapshot_id() else {
                    continue;
                };
                let base_schema_id = src.current_schema_id();
                let scanned = env.run_operator(move || scan_with_locators(src));
                let mut del_pos: BTreeMap<String, Vec<u64>> = BTreeMap::new();
                for sr in &scanned {
                    del_pos
                        .entry(sr.file_path.clone().unwrap())
                        .or_default()
                        .push(sr.pos.unwrap());
                }
                let mut req = IcebergDmlRequest::new(base_snap);
                req.base_schema_id = Some(base_schema_id);
                req.base_spec_id = Some(pre_meta.default_spec_id);
                req.deleted_positions = del_pos;
                req.policy = IcebergDmlPolicy {
                    cow_rewrite_ratio: cow.ratio(),
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env.run_actor(move || commit_iceberg_dml_location(&loc, req, &creds));
                let mut post_state = pre_state.clone();
                post_state.live_rows.clear();
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::Update {
                pick_seed,
                max_rows,
                cow,
            } => {
                if state.live_rows.is_empty() {
                    continue;
                }
                let src = env.open_source(IcebergSnapshotSelector::Current);
                let Some(base_snap) = src.current_snapshot_id() else {
                    continue;
                };
                let base_schema_id = src.current_schema_id();
                let scanned = env.run_operator(move || scan_with_locators(src));
                let mut rng = SplitMix64::new(*pick_seed);
                let n = (*max_rows).min(scanned.len());
                let mut upd_ids = BTreeSet::new();
                let mut del_pos: BTreeMap<String, Vec<u64>> = BTreeMap::new();
                let mut updated_rows = Vec::new();
                let mut rids = Vec::new();
                let mut post_state = pre_state.clone();
                for _ in 0..n {
                    let pick = &scanned[rng.below(scanned.len() as u64) as usize];
                    if upd_ids.insert(pick.id) {
                        del_pos
                            .entry(pick.file_path.clone().unwrap())
                            .or_default()
                            .push(pick.pos.unwrap());
                        let mut new_vals = BTreeMap::new();
                        for c in &state.schema {
                            new_vals.insert(c.field_id, gen_scalar(c.kind, pick.id, &mut rng));
                        }
                        let grow = GoldenRow {
                            values: new_vals,
                            row_id: pick.row_id,
                        };
                        post_state.live_rows.insert(pick.id, grow.clone());
                        updated_rows.push(grow);
                        rids.push(pick.row_id);
                    }
                }
                let refs: Vec<&GoldenRow> = updated_rows.iter().collect();
                let batch = rows_to_batch(&state.schema, &refs, Some(&rids));
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let cow_ratio = cow.ratio();
                let base_spec_id = pre_meta.default_spec_id;
                let res = env.run_actor(move || {
                    let dml_meta =
                        DmlStagingMetadata::load_location(&loc, &creds, &WriteOriginWire::Adhoc)?;
                    let staged = stage_dml_batches_with_row_ids(&dml_meta, &[batch], &loc, &creds)?;
                    let (files, _guard) = staged.into_files_with_guard();
                    let mut req = IcebergDmlRequest::new(base_snap);
                    req.base_schema_id = Some(base_schema_id);
                    req.base_spec_id = Some(base_spec_id);
                    req.deleted_positions = del_pos;
                    req.added_files = files;
                    req.policy = IcebergDmlPolicy {
                        cow_rewrite_ratio: cow_ratio,
                    };
                    commit_iceberg_dml_location(&loc, req, &creds)
                });
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::Merge {
                pick_seed,
                delete_n,
                update_n,
                insert_n,
                cow,
            } => {
                if state.live_rows.is_empty() {
                    continue;
                }
                let src = env.open_source(IcebergSnapshotSelector::Current);
                let Some(base_snap) = src.current_snapshot_id() else {
                    continue;
                };
                let base_schema_id = src.current_schema_id();
                let scanned = env.run_operator(move || scan_with_locators(src));
                let mut rng = SplitMix64::new(*pick_seed);
                let mut touched = BTreeSet::new();
                let mut del_pos: BTreeMap<String, Vec<u64>> = BTreeMap::new();
                let mut staged_rows = Vec::new();
                let mut rids = Vec::new();
                let mut post_state = pre_state.clone();

                for _ in 0..(*delete_n).min(scanned.len()) {
                    let pick = &scanned[rng.below(scanned.len() as u64) as usize];
                    if touched.insert(pick.id) {
                        del_pos
                            .entry(pick.file_path.clone().unwrap())
                            .or_default()
                            .push(pick.pos.unwrap());
                        post_state.live_rows.remove(&pick.id);
                    }
                }
                for _ in 0..(*update_n).min(scanned.len()) {
                    let pick = &scanned[rng.below(scanned.len() as u64) as usize];
                    if touched.insert(pick.id) {
                        del_pos
                            .entry(pick.file_path.clone().unwrap())
                            .or_default()
                            .push(pick.pos.unwrap());
                        let mut new_vals = BTreeMap::new();
                        for c in &state.schema {
                            new_vals.insert(c.field_id, gen_scalar(c.kind, pick.id, &mut rng));
                        }
                        let grow = GoldenRow {
                            values: new_vals,
                            row_id: pick.row_id,
                        };
                        post_state.live_rows.insert(pick.id, grow.clone());
                        staged_rows.push(grow);
                        rids.push(pick.row_id);
                    }
                }
                for _ in 0..*insert_n {
                    let nid = post_state.next_logical_id;
                    post_state.next_logical_id += 1;
                    let mut new_vals = BTreeMap::new();
                    for c in &state.schema {
                        new_vals.insert(c.field_id, gen_scalar(c.kind, nid, &mut rng));
                    }
                    let grow = GoldenRow {
                        values: new_vals,
                        row_id: None,
                    };
                    post_state.live_rows.insert(nid, grow.clone());
                    staged_rows.push(grow);
                    rids.push(None);
                }
                if del_pos.is_empty() && staged_rows.is_empty() {
                    continue;
                }
                let refs: Vec<&GoldenRow> = staged_rows.iter().collect();
                let maybe_batch =
                    (!refs.is_empty()).then(|| rows_to_batch(&state.schema, &refs, Some(&rids)));
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let cow_ratio = cow.ratio();
                let base_spec_id = pre_meta.default_spec_id;
                let res = env.run_actor(move || {
                    let mut req = IcebergDmlRequest::new(base_snap);
                    req.base_schema_id = Some(base_schema_id);
                    req.base_spec_id = Some(base_spec_id);
                    req.deleted_positions = del_pos;
                    req.policy = IcebergDmlPolicy {
                        cow_rewrite_ratio: cow_ratio,
                    };
                    let _guard;
                    if let Some(batch) = maybe_batch {
                        let dml_meta = DmlStagingMetadata::load_location(
                            &loc,
                            &creds,
                            &WriteOriginWire::Adhoc,
                        )?;
                        let staged =
                            stage_dml_batches_with_row_ids(&dml_meta, &[batch], &loc, &creds)?;
                        let (files, guard) = staged.into_files_with_guard();
                        req.added_files = files;
                        _guard = Some(guard);
                    }
                    commit_iceberg_dml_location(&loc, req, &creds)
                });
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterAdd {
                reuse_dropped,
                kind_pick,
                tag_id,
            } => {
                if state.schema.len() >= 11 {
                    continue;
                }
                let col_name = if *reuse_dropped && !state.dropped_names.is_empty() {
                    let candidate = state.dropped_names[0].clone();
                    if state
                        .schema
                        .iter()
                        .any(|c| c.name.eq_ignore_ascii_case(&candidate))
                        || state
                            .partitions
                            .iter()
                            .any(|p| p.partition_field_name.eq_ignore_ascii_case(&candidate))
                    {
                        format!("c_add_{tag_id}")
                    } else {
                        candidate
                    }
                } else {
                    format!("c_add_{tag_id}")
                };
                if state
                    .schema
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(&col_name))
                    || state
                        .partitions
                        .iter()
                        .any(|p| p.partition_field_name.eq_ignore_ascii_case(&col_name))
                {
                    continue;
                }
                let kind = match kind_pick % 3 {
                    0 => ColKind::Int32,
                    1 => ColKind::Utf8,
                    _ => ColKind::Float32,
                };
                let change = TableChange::AddColumn {
                    name: ColumnName {
                        name: col_name.clone(),
                        quoted: false,
                    },
                    ty: ColumnType {
                        data_type: kind.ir_type(),
                        temporal: None,
                    },
                    comment: None,
                    if_not_exists: false,
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.dropped_names.retain(|n| n != &col_name);
                let fid = post_state.next_field_id;
                post_state.next_field_id += 1;
                post_state.current_schema_id += 1;
                post_state.schema.push(GoldenCol {
                    field_id: fid,
                    name: col_name,
                    kind,
                    required: false,
                });
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterRename { col_pick, tag_id } => {
                if state.schema.len() <= 1 {
                    continue;
                }
                let idx = 1 + (*col_pick % (state.schema.len() - 1));
                let old_name = state.schema[idx].name.clone();
                let new_name = format!("r_{}_{tag_id}", state.schema[idx].field_id);
                if state
                    .partitions
                    .iter()
                    .any(|p| p.partition_field_name == new_name)
                {
                    continue;
                }
                let change = TableChange::RenameColumn {
                    name: ColumnName {
                        name: old_name,
                        quoted: false,
                    },
                    new_name: ColumnName {
                        name: new_name.clone(),
                        quoted: false,
                    },
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.current_schema_id += 1;
                post_state.schema[idx].name = new_name;
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterDrop { col_pick } => {
                let droppable: Vec<usize> = state
                    .schema
                    .iter()
                    .enumerate()
                    .filter(|(i, c)| {
                        *i > 0
                            && !state
                                .partitions
                                .iter()
                                .any(|p| p.source_field_id == c.field_id)
                    })
                    .map(|(i, _)| i)
                    .collect();
                if state.schema.len() <= 2 || droppable.is_empty() {
                    continue;
                }
                let idx = droppable[*col_pick % droppable.len()];
                let name = state.schema[idx].name.clone();
                let change = TableChange::DropColumn {
                    name: ColumnName {
                        name: name.clone(),
                        quoted: false,
                    },
                    if_exists: false,
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.current_schema_id += 1;
                post_state.schema.remove(idx);
                if !post_state.dropped_names.contains(&name) {
                    post_state.dropped_names.push(name);
                }
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterWidenInt32 => {
                let Some(idx) = state.schema.iter().position(|c| c.kind == ColKind::Int32) else {
                    continue;
                };
                let name = state.schema[idx].name.clone();
                let change = TableChange::AlterColumn {
                    name: ColumnName {
                        name,
                        quoted: false,
                    },
                    change: ColumnChange::Type(ColumnType {
                        data_type: DataType::Int64,
                        temporal: None,
                    }),
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.current_schema_id += 1;
                post_state.schema[idx].kind = ColKind::Int64;
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterWidenFloat32 => {
                let Some(idx) = state.schema.iter().position(|c| c.kind == ColKind::Float32) else {
                    continue;
                };
                let name = state.schema[idx].name.clone();
                let change = TableChange::AlterColumn {
                    name: ColumnName {
                        name,
                        quoted: false,
                    },
                    change: ColumnChange::Type(ColumnType {
                        data_type: DataType::Float64,
                        temporal: None,
                    }),
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.current_schema_id += 1;
                post_state.schema[idx].kind = ColKind::Float64;
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterWidenDecimal => {
                let Some(idx) = state
                    .schema
                    .iter()
                    .position(|c| c.kind == ColKind::Decimal9)
                else {
                    continue;
                };
                let name = state.schema[idx].name.clone();
                let change = TableChange::AlterColumn {
                    name: ColumnName {
                        name,
                        quoted: false,
                    },
                    change: ColumnChange::Type(ColumnType {
                        data_type: DataType::Decimal(18, 2),
                        temporal: None,
                    }),
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.current_schema_id += 1;
                post_state.schema[idx].kind = ColKind::Decimal18;
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterDropNotNull { col_pick } => {
                let candidates: Vec<usize> = state
                    .schema
                    .iter()
                    .enumerate()
                    .filter(|(i, c)| *i > 0 && c.required && !c.kind.is_nested())
                    .map(|(i, _)| i)
                    .collect();
                if candidates.is_empty() {
                    continue;
                }
                let idx = candidates[*col_pick % candidates.len()];
                let name = state.schema[idx].name.clone();
                let change = TableChange::AlterColumn {
                    name: ColumnName {
                        name,
                        quoted: false,
                    },
                    change: ColumnChange::DropNotNull,
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.current_schema_id += 1;
                post_state.schema[idx].required = false;
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterAddPartition { pick } => {
                if state.partitions.len() >= 2 {
                    continue;
                }
                let candidate = match pick % 13 {
                    0 => state
                        .schema
                        .iter()
                        .find(|c| c.kind == ColKind::Utf8)
                        .map(|c| (c.clone(), PartitionTransform::Identity)),
                    1 => state
                        .schema
                        .iter()
                        .find(|c| matches!(c.kind, ColKind::Int32 | ColKind::Int64))
                        .map(|c| (c.clone(), PartitionTransform::Bucket(4))),
                    2 => state
                        .schema
                        .iter()
                        .find(|c| c.kind == ColKind::Utf8)
                        .map(|c| (c.clone(), PartitionTransform::Truncate(2))),
                    3 => state
                        .schema
                        .iter()
                        .find(|c| c.kind == ColKind::Date32)
                        .map(|c| (c.clone(), PartitionTransform::Year)),
                    4 => state
                        .schema
                        .iter()
                        .find(|c| c.kind == ColKind::Date32)
                        .map(|c| (c.clone(), PartitionTransform::Month)),
                    5 => state
                        .schema
                        .iter()
                        .find(|c| c.kind == ColKind::Date32)
                        .map(|c| (c.clone(), PartitionTransform::Day)),
                    6 => state
                        .schema
                        .iter()
                        .find(|c| c.kind == ColKind::TimestampMicros)
                        .map(|c| (c.clone(), PartitionTransform::Hour)),
                    7 => state
                        .schema
                        .iter()
                        .find(|c| c.kind == ColKind::TimestampMicros)
                        .map(|c| (c.clone(), PartitionTransform::Day)),
                    8 => state
                        .schema
                        .iter()
                        .find(|c| matches!(c.kind, ColKind::Decimal9 | ColKind::Decimal18))
                        .map(|c| (c.clone(), PartitionTransform::Truncate(100))),
                    9 => state
                        .schema
                        .iter()
                        .find(|c| matches!(c.kind, ColKind::Decimal9 | ColKind::Decimal18))
                        .map(|c| (c.clone(), PartitionTransform::Identity)),
                    10 => state
                        .schema
                        .iter()
                        .find(|c| matches!(c.kind, ColKind::Int32 | ColKind::Int64))
                        .map(|c| (c.clone(), PartitionTransform::Identity)),
                    11 => state
                        .schema
                        .iter()
                        .find(|c| matches!(c.kind, ColKind::Float32 | ColKind::Float64))
                        .map(|c| (c.clone(), PartitionTransform::Identity)),
                    _ => state
                        .schema
                        .iter()
                        .find(|c| matches!(c.kind, ColKind::Decimal9 | ColKind::Decimal18))
                        .map(|c| (c.clone(), PartitionTransform::Bucket(4))),
                };
                let Some((col_def, transform)) = candidate else {
                    continue;
                };
                let pf_name = transform.default_field_name(&col_def.name);
                if state.partitions.iter().any(|p| {
                    (p.source_field_id == col_def.field_id && p.transform == transform)
                        || p.partition_field_name.eq_ignore_ascii_case(&pf_name)
                }) {
                    continue;
                }
                let own_identity = transform == PartitionTransform::Identity;
                if state.schema.iter().any(|c| {
                    c.name.eq_ignore_ascii_case(&pf_name)
                        && !(own_identity && c.field_id == col_def.field_id)
                }) {
                    continue;
                }
                let change = TableChange::AddPartitionField {
                    column: ColumnName {
                        name: col_def.name.clone(),
                        quoted: false,
                    },
                    transform,
                    name: None,
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.partitions.push(GoldenPartition {
                    source_field_id: col_def.field_id,
                    partition_field_name: pf_name,
                    transform,
                });
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::AlterDropPartition { pick } => {
                if state.partitions.is_empty() {
                    continue;
                }
                let idx = *pick % state.partitions.len();
                let pf_name = state.partitions[idx].partition_field_name.clone();
                let change = TableChange::DropPartitionField(ColumnName {
                    name: pf_name,
                    quoted: false,
                });
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let mut post_state = pre_state.clone();
                post_state.partitions.remove(idx);
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::ToggleWriteFormat { use_goose } => {
                if state.schema.iter().any(|c| c.kind.is_nested()) {
                    continue;
                }
                let mut props = BTreeMap::new();
                props.insert(
                    "write.format.default".to_owned(),
                    if *use_goose { "goose" } else { "parquet" }.to_owned(),
                );
                let change = TableChange::SetProperties(props);
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env
                    .run_actor(move || alter_table(&loc, &change, &SinkOptions::default(), &creds));
                let post_state = pre_state.clone();
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::ExpireSnapshots => {
                if state.snapshots.len() <= 2 {
                    continue;
                }
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env.run_actor(move || {
                    expire_snapshots_location(&loc, 2, None, &creds, &WriteOriginWire::Adhoc)
                });
                let mut post_state = pre_state.clone();
                if res.is_ok() {
                    let after_meta = env.load_metadata();
                    let live_snap_ids: BTreeSet<i64> =
                        after_meta.snapshots.iter().map(|s| s.snapshot_id).collect();
                    post_state
                        .snapshots
                        .retain(|id, _| live_snap_ids.contains(id));
                    post_state
                        .snapshot_order
                        .retain(|id| live_snap_ids.contains(id));
                }
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
                // Even if S3 faulted with Applied, re-sync retained snapshot set from metadata.
                let after_meta = env.load_metadata();
                let live_snap_ids: BTreeSet<i64> =
                    after_meta.snapshots.iter().map(|s| s.snapshot_id).collect();
                state.snapshots.retain(|id, _| live_snap_ids.contains(id));
                state.snapshot_order.retain(|id| live_snap_ids.contains(id));
                // Verify every zero-copy clone created earlier survived snapshot expiration intact!
                for (cloc, cschema, crows) in &state.clones {
                    let actual = env.run_operator(|| {
                        let csrc = IcebergTableSource::open_location_at(
                            "clone_post_expire",
                            cloc,
                            IcebergSnapshotSelector::Current,
                            env.operator_creds.clone(),
                        )
                        .unwrap_or_else(|e| {
                            panic!("{ctx}: clone {cloc} failed to open after ExpireSnapshots: {e}")
                        });
                        scan_plain(&csrc)
                    });
                    assert_rows_match(
                        &format!("{ctx} [clone survival after ExpireSnapshots]"),
                        cschema,
                        crows,
                        &actual,
                    );
                }
            }

            FuzzOp::RemoveOrphans => {
                if state.current_snapshot_id.is_none() {
                    continue;
                }
                let planted = if matches!(env.backend, BackendMode::Local) {
                    let data_dir = Path::new(&env.location).join("data");
                    std::fs::create_dir_all(&data_dir).unwrap();
                    let p = data_dir.join(format!("lin_orphan_{step_idx}.parquet"));
                    std::fs::write(&p, b"unreferenced-orphan").unwrap();
                    Some(p)
                } else {
                    None
                };
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                // Negative age -> cutoff is in the future so EVERY unreferenced file is eligible
                // and ANY live/DV/manifest/clone-shared file misclassified as orphan fails
                // immediately!
                let res = env.run_actor(move || {
                    remove_orphan_files_location(
                        &loc,
                        Some(-60_000),
                        false,
                        &creds,
                        &WriteOriginWire::Override,
                    )
                });
                let post_state = pre_state.clone();
                let ok = res.is_ok();
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
                if ok && let Some(p) = planted {
                    assert!(
                        !p.exists(),
                        "{ctx}: remove_orphan_files failed to delete planted orphan {}",
                        p.display()
                    );
                }
                // Verify all zero-copy clones survived orphan cleanup intact!
                for (cloc, cschema, crows) in &state.clones {
                    let actual = env.run_operator(|| {
                        let csrc = IcebergTableSource::open_location_at(
                            "clone_post_orphan_gc",
                            cloc,
                            IcebergSnapshotSelector::Current,
                            env.operator_creds.clone(),
                        )
                        .unwrap_or_else(|e| {
                            panic!("{ctx}: clone {cloc} failed after RemoveOrphans: {e}")
                        });
                        scan_plain(&csrc)
                    });
                    assert_rows_match(
                        &format!("{ctx} [clone survival after RemoveOrphans]"),
                        cschema,
                        crows,
                        &actual,
                    );
                }
            }

            FuzzOp::BurstInserts { rng_seed } => {
                if !matches!(env.backend, BackendMode::Local) {
                    continue;
                }
                let mut rng = SplitMix64::new(*rng_seed);
                let opts = state.sink_options(pre_meta.default_spec_id, false);
                for _ in 0..16 {
                    let nid = state.next_logical_id;
                    state.next_logical_id += 1;
                    let mut values = BTreeMap::new();
                    for c in &state.schema {
                        values.insert(c.field_id, gen_scalar(c.kind, nid, &mut rng));
                    }
                    let grow = GoldenRow {
                        values,
                        row_id: None,
                    };
                    let batch = rows_to_batch(&state.schema, &[&grow], None);
                    let ir_schema = batch.schema.clone();
                    env.run_operator(|| {
                        let dml_meta = DmlStagingMetadata::load_location(
                            &env.location,
                            &env.operator_creds,
                            &WriteOriginWire::Adhoc,
                        )
                        .unwrap();
                        let staged = stage_dml_batches_to_parquet(
                            &dml_meta,
                            &[batch],
                            &env.location,
                            &env.operator_creds,
                        )
                        .unwrap();
                        let (files, _guard) = staged.into_files_with_guard();
                        IcebergTableWriter::commit_parquet_files_location_with_options(
                            &env.location,
                            &ir_schema,
                            &[],
                            &files,
                            SinkWriteMode::Append,
                            &opts,
                            &env.operator_creds,
                        )
                        .unwrap();
                    });
                    state.live_rows.insert(nid, grow);
                }
            }

            FuzzOp::Optimize => {
                if state.current_snapshot_id.is_none() {
                    continue;
                }
                let is_local = matches!(env.backend, BackendMode::Local);
                let loc = env.location.clone();
                let creds = env.actor_creds.clone();
                let res = env.run_actor(move || run_compaction_location(is_local, &loc, &creds));
                let post_state = pre_state.clone();
                reconcile_outcome(
                    &env, &mut state, &pre_state, post_state, &pre_meta, res, &ctx,
                );
            }

            FuzzOp::CloneCheck {
                historical,
                mutate_seed,
            } => {
                if !matches!(env.backend, BackendMode::Local) || state.snapshots.is_empty() {
                    continue;
                }
                let mut rng = SplitMix64::new(*mutate_seed);
                let snap_ids: Vec<i64> = state.snapshots.keys().copied().collect();
                let (selector, mut clone_rows, clone_schema) = if *historical {
                    let pick = snap_ids[rng.below(snap_ids.len() as u64) as usize];
                    let gs = &state.snapshots[&pick];
                    (
                        IcebergSnapshotSelector::SnapshotId(pick),
                        gs.rows.clone(),
                        gs.schema.clone(),
                    )
                } else {
                    (
                        IcebergSnapshotSelector::Current,
                        state.live_rows.clone(),
                        state.schema.clone(),
                    )
                };
                let clone_dir = env._local_dir.path().join(format!("clone_{step_idx}"));
                let clone_loc = clone_dir.to_string_lossy().into_owned();
                let req = IcebergCloneRequest {
                    selector,
                    replace: true,
                    write_origin: WriteOriginWire::Adhoc,
                    target_catalog: None,
                };
                env.run_operator(|| {
                    clone_iceberg_table(
                        &env.location,
                        None,
                        &env.operator_creds,
                        &clone_loc,
                        &env.operator_creds,
                        req,
                    )
                })
                .unwrap_or_else(|e| panic!("{ctx}: clone failed: {e}"));

                let initial_rows = env.run_operator(|| {
                    let clone_src = IcebergTableSource::open_location_at(
                        "clone",
                        &clone_loc,
                        IcebergSnapshotSelector::Current,
                        env.operator_creds.clone(),
                    )
                    .unwrap();
                    scan_plain(&clone_src)
                });
                assert_rows_match(
                    &format!("{ctx} [clone initial]"),
                    &clone_schema,
                    &clone_rows,
                    &initial_rows,
                );

                // Mutate clone (append 1 row respecting clone's active partition spec) and verify
                // isolation!
                let cid = 900_000 + step_idx as i64;
                let mut cvals = BTreeMap::new();
                for c in &clone_schema {
                    cvals.insert(c.field_id, gen_scalar(c.kind, cid, &mut rng));
                }
                let crow = GoldenRow {
                    values: cvals,
                    row_id: None,
                };
                let batch = rows_to_batch(&clone_schema, &[&crow], None);
                let clone_meta = IcebergTableMetadata::load_from_table_dir(&clone_dir).unwrap();
                let mut clone_opts = SinkOptions::default();
                if let Ok(Some(spec)) = clone_meta.active_partition_spec() {
                    let cur_ice_schema = clone_meta.current_schema().unwrap();
                    for pf in &spec.fields {
                        if let Some(sid) = pf.source_id
                            && let Some(src_field) =
                                cur_ice_schema.fields.iter().find(|f| f.id == sid)
                            && let Some(tf) = PartitionTransform::parse(&pf.transform)
                        {
                            clone_opts.iceberg_partitions.push(PartitionConfig {
                                source_col: src_field.name.clone(),
                                partition_field_name: pf.name.clone(),
                                transform: tf,
                            });
                        }
                    }
                }
                env.run_operator(|| {
                    let dml_meta = DmlStagingMetadata::load_location(
                        &clone_loc,
                        &env.operator_creds,
                        &WriteOriginWire::Adhoc,
                    )
                    .unwrap();
                    let staged = stage_dml_batches_to_parquet(
                        &dml_meta,
                        &[batch],
                        &clone_loc,
                        &env.operator_creds,
                    )
                    .unwrap();
                    let (files, _guard) = staged.into_files_with_guard();
                    IcebergTableWriter::commit_parquet_files_location_with_options(
                        &clone_loc,
                        dml_meta.schema(),
                        &[],
                        &files,
                        SinkWriteMode::Append,
                        &clone_opts,
                        &env.operator_creds,
                    )
                    .unwrap();
                });
                clone_rows.insert(cid, crow);
                let after_rows = env.run_operator(|| {
                    let after_clone_src = IcebergTableSource::open_location_at(
                        "clone_after",
                        &clone_loc,
                        IcebergSnapshotSelector::Current,
                        env.operator_creds.clone(),
                    )
                    .unwrap();
                    scan_plain(&after_clone_src)
                });
                assert_rows_match(
                    &format!("{ctx} [clone post-append]"),
                    &clone_schema,
                    &clone_rows,
                    &after_rows,
                );
                state.clones.push((clone_loc, clone_schema, clone_rows));
            }

            FuzzOp::ConcurrentOcc {
                intervening,
                policy,
                stale_update,
                pick_seed,
            } => {
                if state.live_rows.len() < 2 {
                    continue;
                }
                let src_a = env.open_source(IcebergSnapshotSelector::Current);
                let Some(base_snap_a) = src_a.current_snapshot_id() else {
                    continue;
                };
                let base_schema_a = src_a.current_schema_id();
                let base_spec_a = pre_meta.default_spec_id;
                let scanned_a = env.run_operator(move || scan_with_locators(src_a));
                if scanned_a.len() < 2 {
                    continue;
                }
                let mut rng = SplitMix64::new(*pick_seed);
                let idx_a = rng.below(scanned_a.len() as u64) as usize;
                let idx_b = (idx_a + 1) % scanned_a.len();
                let row_a = &scanned_a[idx_a];
                let row_b = &scanned_a[idx_b];

                // If stale_update, stage Actor A's replacement batch BEFORE Actor B commits!
                let mut updated_row_a = None;
                let mut staged_a_opt = None;
                if *stale_update {
                    let mut new_vals = BTreeMap::new();
                    for c in &state.schema {
                        new_vals.insert(c.field_id, gen_scalar(c.kind, row_a.id, &mut rng));
                    }
                    let grow = GoldenRow {
                        values: new_vals,
                        row_id: row_a.row_id,
                    };
                    let batch = rows_to_batch(&state.schema, &[&grow], Some(&[row_a.row_id]));
                    let staged = env
                        .run_operator(|| {
                            let dm = DmlStagingMetadata::load_location(
                                &env.location,
                                &env.operator_creds,
                                &WriteOriginWire::Adhoc,
                            )?;
                            stage_dml_batches_with_row_ids(
                                &dm,
                                &[batch],
                                &env.location,
                                &env.operator_creds,
                            )
                        })
                        .unwrap();
                    updated_row_a = Some(grow);
                    staged_a_opt = Some(staged);
                }

                // Actor B commits an intervening operation cleanly via operator credentials.
                let mut state_after_b = state.clone();
                let mut schema_changed = false;
                let mut spec_changed = false;
                let mut b_applied = false;
                match intervening {
                    OccIntervening::AlterAddCol => {
                        let cname = format!("occ_col_{step_idx}");
                        if !state_after_b
                            .schema
                            .iter()
                            .any(|c| c.name.eq_ignore_ascii_case(&cname))
                            && !state_after_b
                                .partitions
                                .iter()
                                .any(|p| p.partition_field_name.eq_ignore_ascii_case(&cname))
                        {
                            let ch = TableChange::AddColumn {
                                name: ColumnName {
                                    name: cname.clone(),
                                    quoted: false,
                                },
                                ty: ColumnType {
                                    data_type: DataType::Int32,
                                    temporal: None,
                                },
                                comment: None,
                                if_not_exists: false,
                            };
                            env.run_operator(|| {
                                alter_table(
                                    &env.location,
                                    &ch,
                                    &SinkOptions::default(),
                                    &env.operator_creds,
                                )
                            })
                            .unwrap();
                            let fid = state_after_b.next_field_id;
                            state_after_b.next_field_id += 1;
                            state_after_b.current_schema_id += 1;
                            state_after_b.schema.push(GoldenCol {
                                field_id: fid,
                                name: cname,
                                kind: ColKind::Int32,
                                required: false,
                            });
                            schema_changed = true;
                            b_applied = true;
                        }
                    }
                    OccIntervening::AlterDropCol => {
                        if state_after_b.schema.len() > 2
                            && let Some(idx) =
                                state_after_b.schema.iter().enumerate().skip(1).find_map(
                                    |(i, c)| {
                                        (!state_after_b
                                            .partitions
                                            .iter()
                                            .any(|p| p.source_field_id == c.field_id))
                                        .then_some(i)
                                    },
                                )
                        {
                            let cname = state_after_b.schema[idx].name.clone();
                            let ch = TableChange::DropColumn {
                                name: ColumnName {
                                    name: cname.clone(),
                                    quoted: false,
                                },
                                if_exists: false,
                            };
                            env.run_operator(|| {
                                alter_table(
                                    &env.location,
                                    &ch,
                                    &SinkOptions::default(),
                                    &env.operator_creds,
                                )
                            })
                            .unwrap();
                            state_after_b.current_schema_id += 1;
                            state_after_b.schema.remove(idx);
                            if !state_after_b.dropped_names.contains(&cname) {
                                state_after_b.dropped_names.push(cname);
                            }
                            schema_changed = true;
                            b_applied = true;
                        }
                    }
                    OccIntervening::AlterWidenInt32 => {
                        if let Some(idx) = state_after_b
                            .schema
                            .iter()
                            .position(|c| c.kind == ColKind::Int32)
                        {
                            let cname = state_after_b.schema[idx].name.clone();
                            let ch = TableChange::AlterColumn {
                                name: ColumnName {
                                    name: cname,
                                    quoted: false,
                                },
                                change: ColumnChange::Type(ColumnType {
                                    data_type: DataType::Int64,
                                    temporal: None,
                                }),
                            };
                            env.run_operator(|| {
                                alter_table(
                                    &env.location,
                                    &ch,
                                    &SinkOptions::default(),
                                    &env.operator_creds,
                                )
                            })
                            .unwrap();
                            state_after_b.current_schema_id += 1;
                            state_after_b.schema[idx].kind = ColKind::Int64;
                            schema_changed = true;
                            b_applied = true;
                        }
                    }
                    OccIntervening::AlterAddPartition => {
                        let col_def = state_after_b.schema[0].clone();
                        let tf = PartitionTransform::Bucket(8);
                        let pf_name = tf.default_field_name(&col_def.name);
                        if !state_after_b.partitions.iter().any(|p| {
                            (p.source_field_id == col_def.field_id && p.transform == tf)
                                || p.partition_field_name.eq_ignore_ascii_case(&pf_name)
                        }) {
                            let ch = TableChange::AddPartitionField {
                                column: ColumnName {
                                    name: col_def.name.clone(),
                                    quoted: false,
                                },
                                transform: tf,
                                name: None,
                            };
                            env.run_operator(|| {
                                alter_table(
                                    &env.location,
                                    &ch,
                                    &SinkOptions::default(),
                                    &env.operator_creds,
                                )
                            })
                            .unwrap();
                            state_after_b.partitions.push(GoldenPartition {
                                source_field_id: col_def.field_id,
                                partition_field_name: pf_name,
                                transform: tf,
                            });
                            spec_changed = true;
                            b_applied = true;
                        }
                    }
                    OccIntervening::Optimize => {
                        let is_local = matches!(env.backend, BackendMode::Local);
                        let res_b = env.run_operator(|| {
                            run_compaction_location(is_local, &env.location, &env.operator_creds)
                        });
                        b_applied = res_b.unwrap_or(false);
                    }
                    OccIntervening::DisjointInsert => {
                        let nid = state_after_b.next_logical_id;
                        state_after_b.next_logical_id += 1;
                        let mut vals = BTreeMap::new();
                        for c in &state_after_b.schema {
                            vals.insert(c.field_id, gen_scalar(c.kind, nid, &mut rng));
                        }
                        let row = GoldenRow {
                            values: vals,
                            row_id: None,
                        };
                        let batch = rows_to_batch(&state_after_b.schema, &[&row], None);
                        let opts_b = state_after_b.sink_options(pre_meta.default_spec_id, false);
                        env.run_operator(|| {
                            let dm = DmlStagingMetadata::load_location(
                                &env.location,
                                &env.operator_creds,
                                &WriteOriginWire::Adhoc,
                            )?;
                            let staged = stage_dml_batches_to_parquet(
                                &dm,
                                &[batch],
                                &env.location,
                                &env.operator_creds,
                            )?;
                            let (files, _guard) = staged.into_files_with_guard();
                            IcebergTableWriter::commit_parquet_files_location_with_options(
                                &env.location,
                                dm.schema(),
                                &[],
                                &files,
                                SinkWriteMode::Append,
                                &opts_b,
                                &env.operator_creds,
                            )
                        })
                        .unwrap();
                        state_after_b.live_rows.insert(nid, row);
                        b_applied = true;
                    }
                    OccIntervening::DisjointDelete => {
                        let mut req_b = IcebergDmlRequest::new(base_snap_a);
                        req_b.base_schema_id = Some(base_schema_a);
                        req_b.base_spec_id = Some(base_spec_a);
                        req_b.policy = IcebergDmlPolicy {
                            cow_rewrite_ratio: 1.0,
                        };
                        req_b
                            .deleted_positions
                            .insert(row_b.file_path.clone().unwrap(), vec![row_b.pos.unwrap()]);
                        env.run_operator(|| {
                            commit_iceberg_dml_location(&env.location, req_b, &env.operator_creds)
                        })
                        .unwrap();
                        state_after_b.live_rows.remove(&row_b.id);
                        b_applied = true;
                    }
                    OccIntervening::OverlappingDelete => {
                        let mut req_b = IcebergDmlRequest::new(base_snap_a);
                        req_b.base_schema_id = Some(base_schema_a);
                        req_b.base_spec_id = Some(base_spec_a);
                        req_b.policy = IcebergDmlPolicy {
                            cow_rewrite_ratio: 1.0,
                        };
                        req_b
                            .deleted_positions
                            .insert(row_a.file_path.clone().unwrap(), vec![row_a.pos.unwrap()]);
                        env.run_operator(|| {
                            commit_iceberg_dml_location(&env.location, req_b, &env.operator_creds)
                        })
                        .unwrap();
                        state_after_b.live_rows.remove(&row_a.id);
                        b_applied = true;
                    }
                }
                if !b_applied {
                    continue;
                }
                state = state_after_b;
                verify_state_and_sync_lineage(
                    &env,
                    &mut state,
                    &mut verify_rng,
                    &format!("{ctx} [after actor B]"),
                );

                // Actor A now attempts its stale DELETE or UPDATE anchored at `(base_snap_a,
                // base_schema_a, base_spec_a)`.
                let mut req_a = IcebergDmlRequest::new(base_snap_a);
                req_a.base_schema_id = Some(base_schema_a);
                req_a.base_spec_id = Some(base_spec_a);
                req_a.conflict_policy = *policy;
                req_a.policy = IcebergDmlPolicy {
                    cow_rewrite_ratio: 1.0,
                };
                req_a
                    .deleted_positions
                    .insert(row_a.file_path.clone().unwrap(), vec![row_a.pos.unwrap()]);
                let _guard_a = if let Some(staged) = staged_a_opt {
                    let (files, guard) = staged.into_files_with_guard();
                    req_a.added_files = files;
                    Some(guard)
                } else {
                    None
                };
                let res_a = env.run_operator(|| {
                    commit_iceberg_dml_location(&env.location, req_a, &env.operator_creds)
                });
                match res_a {
                    Ok(report) => {
                        assert!(
                            !schema_changed,
                            "{ctx}: stale DML bypassed concurrent ALTER TABLE schema change!"
                        );
                        assert!(
                            !spec_changed,
                            "{ctx}: stale DML bypassed concurrent partition spec evolution!"
                        );
                        assert!(
                            !matches!(intervening, OccIntervening::OverlappingDelete),
                            "{ctx}: stale DML bypassed overlapping DELETE conflict!"
                        );
                        assert!(
                            !matches!(intervening, OccIntervening::Optimize),
                            "{ctx}: stale DML bypassed OPTIMIZE replacement of target data file!"
                        );
                        assert!(
                            report.committed,
                            "{ctx}: expected committed report on rebased DML"
                        );
                        if let Some(upd) = updated_row_a {
                            state.live_rows.insert(row_a.id, upd);
                        } else {
                            state.live_rows.remove(&row_a.id);
                        }
                    }
                    Err(err) => {
                        assert_eq!(
                            err.code,
                            ErrorCode::CasConflict,
                            "{ctx}: stale concurrent DML failed with unexpected non-CAS error: {err}"
                        );
                    }
                }
            }

            FuzzOp::ConcurrentDualS3 {
                pair,
                policy,
                pick_seed,
            } => {
                let Some(world) = &env.world else {
                    continue;
                };
                if state.live_rows.len() < 2 {
                    continue;
                }
                let mut rng = SplitMix64::new(*pick_seed);
                let loc0 = env.location.clone();
                let loc1 = env.location.clone();
                let creds0 = env.actor_creds.clone();
                let creds1 = env.actor1_creds.clone();
                let opts = state.sink_options(pre_meta.default_spec_id, false);

                match pair {
                    DualS3Pair::InsertVsInsert => {
                        let id0 = state.next_logical_id;
                        let id1 = state.next_logical_id + 1;
                        let mut v0 = BTreeMap::new();
                        let mut v1 = BTreeMap::new();
                        for c in &state.schema {
                            v0.insert(c.field_id, gen_scalar(c.kind, id0, &mut rng));
                            v1.insert(c.field_id, gen_scalar(c.kind, id1, &mut rng));
                        }
                        let r0 = GoldenRow {
                            values: v0,
                            row_id: None,
                        };
                        let r1 = GoldenRow {
                            values: v1,
                            row_id: None,
                        };
                        let b0 = rows_to_batch(&state.schema, &[&r0], None);
                        let b1 = rows_to_batch(&state.schema, &[&r1], None);
                        let s0 = b0.schema.clone();
                        let s1 = b1.schema.clone();
                        let o0 = opts.clone();
                        let o1 = opts;

                        let results = world.run(vec![
                            Box::new(move || -> exn::Result<(), goose_io::IoError> {
                                let dm = DmlStagingMetadata::load_location(
                                    &loc0,
                                    &creds0,
                                    &WriteOriginWire::Adhoc,
                                )?;
                                let staged =
                                    stage_dml_batches_to_parquet(&dm, &[b0], &loc0, &creds0)?;
                                let (files, _g) = staged.into_files_with_guard();
                                IcebergTableWriter::commit_parquet_files_location_with_options(
                                    &loc0,
                                    &s0,
                                    &[],
                                    &files,
                                    SinkWriteMode::Append,
                                    &o0,
                                    &creds0,
                                )?;
                                Ok(())
                            }),
                            Box::new(move || -> exn::Result<(), goose_io::IoError> {
                                let dm = DmlStagingMetadata::load_location(
                                    &loc1,
                                    &creds1,
                                    &WriteOriginWire::Adhoc,
                                )?;
                                let staged =
                                    stage_dml_batches_to_parquet(&dm, &[b1], &loc1, &creds1)?;
                                let (files, _g) = staged.into_files_with_guard();
                                IcebergTableWriter::commit_parquet_files_location_with_options(
                                    &loc1,
                                    &s1,
                                    &[],
                                    &files,
                                    SinkWriteMode::Append,
                                    &o1,
                                    &creds1,
                                )?;
                                Ok(())
                            }),
                        ]);

                        // Check linearizability: any actor returning Ok MUST be visible; final rows
                        // MUST equal one of the 4 valid subsets of `{r0, r1}`!
                        let mut candidates = Vec::new();
                        for inc0 in [false, true] {
                            for inc1 in [false, true] {
                                if results[0].is_ok() && !inc0 {
                                    continue;
                                }
                                if results[1].is_ok() && !inc1 {
                                    continue;
                                }
                                let mut cand = pre_state.clone();
                                cand.next_logical_id = id1 + 1;
                                if inc0 {
                                    cand.live_rows.insert(id0, r0.clone());
                                }
                                if inc1 {
                                    cand.live_rows.insert(id1, r1.clone());
                                }
                                candidates.push(cand);
                            }
                        }
                        reconcile_linearizable(&env, &mut state, candidates, &ctx);
                    }
                    DualS3Pair::InsertVsOptimize => {
                        let id0 = state.next_logical_id;
                        let mut v0 = BTreeMap::new();
                        for c in &state.schema {
                            v0.insert(c.field_id, gen_scalar(c.kind, id0, &mut rng));
                        }
                        let r0 = GoldenRow {
                            values: v0,
                            row_id: None,
                        };
                        let b0 = rows_to_batch(&state.schema, &[&r0], None);
                        let s0 = b0.schema.clone();
                        let results = world.run(vec![
                            Box::new(move || -> exn::Result<(), goose_io::IoError> {
                                let dm = DmlStagingMetadata::load_location(
                                    &loc0,
                                    &creds0,
                                    &WriteOriginWire::Adhoc,
                                )?;
                                let staged =
                                    stage_dml_batches_to_parquet(&dm, &[b0], &loc0, &creds0)?;
                                let (files, _g) = staged.into_files_with_guard();
                                IcebergTableWriter::commit_parquet_files_location_with_options(
                                    &loc0,
                                    &s0,
                                    &[],
                                    &files,
                                    SinkWriteMode::Append,
                                    &opts,
                                    &creds0,
                                )?;
                                Ok(())
                            }),
                            Box::new(move || -> exn::Result<(), goose_io::IoError> {
                                run_compaction_location(false, &loc1, &creds1)?;
                                Ok(())
                            }),
                        ]);
                        let mut candidates = Vec::new();
                        for inc0 in [false, true] {
                            if results[0].is_ok() && !inc0 {
                                continue;
                            }
                            let mut cand = pre_state.clone();
                            cand.next_logical_id = id0 + 1;
                            if inc0 {
                                cand.live_rows.insert(id0, r0.clone());
                            }
                            candidates.push(cand);
                        }
                        reconcile_linearizable(&env, &mut state, candidates, &ctx);
                    }
                    DualS3Pair::DeleteVsInsert => {
                        let src = env.open_source(IcebergSnapshotSelector::Current);
                        let Some(base_snap) = src.current_snapshot_id() else {
                            continue;
                        };
                        let base_schema = src.current_schema_id();
                        let base_spec = pre_meta.default_spec_id;
                        let scanned = env.run_operator(move || scan_with_locators(src));
                        let pick = &scanned[rng.below(scanned.len() as u64) as usize];
                        let del_id = pick.id;
                        let del_file = pick.file_path.clone().unwrap();
                        let del_pos = pick.pos.unwrap();

                        let id1 = state.next_logical_id;
                        let mut v1 = BTreeMap::new();
                        for c in &state.schema {
                            v1.insert(c.field_id, gen_scalar(c.kind, id1, &mut rng));
                        }
                        let r1 = GoldenRow {
                            values: v1,
                            row_id: None,
                        };
                        let b1 = rows_to_batch(&state.schema, &[&r1], None);
                        let s1 = b1.schema.clone();
                        let pol = *policy;

                        let results = world.run(vec![
                            Box::new(move || -> exn::Result<(), goose_io::IoError> {
                                let mut req = IcebergDmlRequest::new(base_snap);
                                req.base_schema_id = Some(base_schema);
                                req.base_spec_id = Some(base_spec);
                                req.conflict_policy = pol;
                                req.policy = IcebergDmlPolicy {
                                    cow_rewrite_ratio: 1.0,
                                };
                                req.deleted_positions.insert(del_file, vec![del_pos]);
                                commit_iceberg_dml_location(&loc0, req, &creds0)?;
                                Ok(())
                            }),
                            Box::new(move || -> exn::Result<(), goose_io::IoError> {
                                let dm = DmlStagingMetadata::load_location(
                                    &loc1,
                                    &creds1,
                                    &WriteOriginWire::Adhoc,
                                )?;
                                let staged =
                                    stage_dml_batches_to_parquet(&dm, &[b1], &loc1, &creds1)?;
                                let (files, _g) = staged.into_files_with_guard();
                                IcebergTableWriter::commit_parquet_files_location_with_options(
                                    &loc1,
                                    &s1,
                                    &[],
                                    &files,
                                    SinkWriteMode::Append,
                                    &opts,
                                    &creds1,
                                )?;
                                Ok(())
                            }),
                        ]);
                        let mut candidates = Vec::new();
                        for did_del in [false, true] {
                            for did_ins in [false, true] {
                                if results[0].is_ok() && !did_del {
                                    continue;
                                }
                                if results[1].is_ok() && !did_ins {
                                    continue;
                                }
                                let mut cand = pre_state.clone();
                                cand.next_logical_id = id1 + 1;
                                if did_del {
                                    cand.live_rows.remove(&del_id);
                                }
                                if did_ins {
                                    cand.live_rows.insert(id1, r1.clone());
                                }
                                candidates.push(cand);
                            }
                        }
                        reconcile_linearizable(&env, &mut state, candidates, &ctx);
                    }
                    DualS3Pair::DisjointDeleteVsDelete => {
                        let src = env.open_source(IcebergSnapshotSelector::Current);
                        let Some(base_snap) = src.current_snapshot_id() else {
                            continue;
                        };
                        let base_schema = src.current_schema_id();
                        let base_spec = pre_meta.default_spec_id;
                        let scanned = env.run_operator(move || scan_with_locators(src));
                        if scanned.len() < 2 {
                            continue;
                        }
                        let i0 = rng.below(scanned.len() as u64) as usize;
                        let i1 = (i0 + 1) % scanned.len();
                        let id0 = scanned[i0].id;
                        let f0 = scanned[i0].file_path.clone().unwrap();
                        let p0 = scanned[i0].pos.unwrap();
                        let id1 = scanned[i1].id;
                        let f1 = scanned[i1].file_path.clone().unwrap();
                        let p1 = scanned[i1].pos.unwrap();
                        let pol = *policy;

                        let results = world.run(vec![
                            Box::new(move || -> exn::Result<(), goose_io::IoError> {
                                let mut req = IcebergDmlRequest::new(base_snap);
                                req.base_schema_id = Some(base_schema);
                                req.base_spec_id = Some(base_spec);
                                req.conflict_policy = pol;
                                req.policy = IcebergDmlPolicy {
                                    cow_rewrite_ratio: 1.0,
                                };
                                req.deleted_positions.insert(f0, vec![p0]);
                                commit_iceberg_dml_location(&loc0, req, &creds0)?;
                                Ok(())
                            }),
                            Box::new(move || -> exn::Result<(), goose_io::IoError> {
                                let mut req = IcebergDmlRequest::new(base_snap);
                                req.base_schema_id = Some(base_schema);
                                req.base_spec_id = Some(base_spec);
                                req.conflict_policy = pol;
                                req.policy = IcebergDmlPolicy {
                                    cow_rewrite_ratio: 1.0,
                                };
                                req.deleted_positions.insert(f1, vec![p1]);
                                commit_iceberg_dml_location(&loc1, req, &creds1)?;
                                Ok(())
                            }),
                        ]);
                        let mut candidates = Vec::new();
                        for d0 in [false, true] {
                            for d1 in [false, true] {
                                if results[0].is_ok() && !d0 {
                                    continue;
                                }
                                if results[1].is_ok() && !d1 {
                                    continue;
                                }
                                let mut cand = pre_state.clone();
                                if d0 {
                                    cand.live_rows.remove(&id0);
                                }
                                if d1 {
                                    cand.live_rows.remove(&id1);
                                }
                                candidates.push(cand);
                            }
                        }
                        reconcile_linearizable(&env, &mut state, candidates, &ctx);
                    }
                }
            }
        }

        verify_state_and_sync_lineage(&env, &mut state, &mut verify_rng, &ctx);
    }

    env.close();
}

/// Checks that after a 2-actor concurrent fault-injected S3 step, the actual table contents
/// match one of the mathematically valid linearizable outcomes (no lost updates, no torn writes).
fn reconcile_linearizable(
    env: &Env,
    state: &mut GoldenState,
    candidates: Vec<GoldenState>,
    ctx: &str,
) {
    let src = env.open_source(IcebergSnapshotSelector::Current);
    let actual = env.run_operator(|| scan_plain(&src));
    for cand in candidates {
        if rows_match_bool(&cand.schema, &cand.live_rows, &actual) {
            *state = cand;
            return;
        }
    }
    panic!(
        "{ctx}: LINEARIZABILITY VIOLATION after concurrent 2-actor S3 execution!\nactual rows ({}): {actual:?}",
        actual.len()
    );
}

/// Reconciles an operation's outcome under optional simulated object-store faults.
fn reconcile_outcome<T>(
    env: &Env,
    state: &mut GoldenState,
    pre_state: &GoldenState,
    post_state: GoldenState,
    pre_meta: &IcebergTableMetadata,
    res: exn::Result<T, goose_io::IoError>,
    ctx: &str,
) {
    match res {
        Ok(_) => {
            *state = post_state;
        }
        Err(err) => {
            if matches!(env.backend, BackendMode::Local) {
                panic!("{ctx}: unexpected failure in local mode: {err}");
            }
            let after_meta = env.load_metadata();
            let advanced = after_meta.current_snapshot_id != pre_meta.current_snapshot_id
                || after_meta.current_schema_id != pre_meta.current_schema_id
                || after_meta.default_spec_id != pre_meta.default_spec_id;
            let src = env.open_source(IcebergSnapshotSelector::Current);
            let actual = env.run_operator(|| scan_plain(&src));
            if !advanced {
                assert_rows_match(
                    &format!("{ctx} [atomicity rollback after {err}]"),
                    &pre_state.schema,
                    &pre_state.live_rows,
                    &actual,
                );
                *state = pre_state.clone();
            } else {
                assert!(
                    rows_match_bool(&post_state.schema, &post_state.live_rows, &actual)
                        && after_meta.current_schema_id == post_state.current_schema_id,
                    "{ctx}: partial/corrupted state after fault {err}! meta_schema={} pre_schema={} post_schema={} actual_rows={}",
                    after_meta.current_schema_id,
                    pre_state.current_schema_id,
                    post_state.current_schema_id,
                    actual.len()
                );
                *state = post_state;
            }
        }
    }
}

/// Delta-shrinks a failing history plan (prefix truncation + single-step elimination) so
/// bug reports surface the shortest reproducible operation trace.
fn shrink_plan(orig: &HistoryPlan) -> HistoryPlan {
    let fails =
        |p: &HistoryPlan| std::panic::catch_unwind(AssertUnwindSafe(|| execute_plan(p))).is_err();
    let mut best = orig.clone();
    for len in 1..best.ops.len() {
        let mut candidate = best.clone();
        candidate.ops.truncate(len);
        if fails(&candidate) {
            best = candidate;
            break;
        }
    }
    let mut i = 1;
    while i < best.ops.len() {
        let mut candidate = best.clone();
        candidate.ops.remove(i);
        if fails(&candidate) {
            best = candidate;
        } else {
            i += 1;
        }
    }
    best
}

fn parse_seeds() -> Vec<u64> {
    let ctx = goose_ir::GlobalContext::current();
    if let Some(single) = ctx.env_var("GOOSE_ICEBERG_FUZZ_SEED")
        && let Ok(seed) = single.trim().parse::<u64>()
    {
        return vec![seed];
    }
    let count = ctx
        .env_var("GOOSE_ICEBERG_FUZZ_SEEDS")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_SEEDS);
    let base = ctx
        .env_var("GOOSE_ICEBERG_FUZZ_BASE_SEED")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    (base..base + count).collect()
}

#[test]
fn iceberg_v2_v3_linearizability_fuzzer() {
    let seeds = parse_seeds();
    let total = seeds.len();
    if total == 1 {
        let seed = seeds[0];
        let plan = generate_plan(seed);
        let res = std::panic::catch_unwind(AssertUnwindSafe(|| execute_plan(&plan)));
        if let Err(payload) = res {
            let msg = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("<non-string panic>");
            let shrunk = shrink_plan(&plan);
            panic!(
                "{}\nIceberg linearizability violation (seed={seed}, v{}, nested={}, backend={:?}):\n{msg}\nShrunk history ({} ops of {}): {:#?}",
                replay_banner(seed),
                shrunk.format_version,
                shrunk.has_nested,
                shrunk.backend,
                shrunk.ops.len(),
                plan.ops.len(),
                shrunk.ops
            );
        }
        return;
    }

    let queue = Mutex::new(seeds);
    let failures: Mutex<Vec<(u64, String)>> = Mutex::new(Vec::new());
    let host_parallelism = goose_ir::GlobalContext::current()
        .available_parallelism()
        .max(1);
    let workers = PARALLEL_WORKERS.min(host_parallelism).min(total);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let Some(seed) = queue.lock().pop() else {
                        break;
                    };
                    let plan = generate_plan(seed);
                    if let Err(payload) =
                        std::panic::catch_unwind(AssertUnwindSafe(|| execute_plan(&plan)))
                    {
                        let msg = payload
                            .downcast_ref::<String>()
                            .map(String::as_str)
                            .or_else(|| payload.downcast_ref::<&str>().copied())
                            .unwrap_or("<non-string panic>")
                            .to_owned();
                        let shrunk = shrink_plan(&plan);
                        let report = format!(
                            "{}\nseed={seed} v{} nested={} backend={:?} shrunk={} ops (of {}):\n  err: {msg}\n  ops: {:?}",
                            replay_banner(seed),
                            shrunk.format_version,
                            shrunk.has_nested,
                            shrunk.backend,
                            shrunk.ops.len(),
                            plan.ops.len(),
                            shrunk.ops
                        );
                        failures.lock().push((seed, report));
                    }
                }
            });
        }
    });

    let mut failures = failures.into_inner();
    failures.sort_by_key(|(s, _)| *s);
    if !failures.is_empty() {
        let first_banner = replay_banner(failures[0].0);
        let summary = failures
            .iter()
            .take(8)
            .map(|(_, r)| r.as_str())
            .collect::<Vec<_>>()
            .join("\n---\n");
        panic!(
            "{first_banner}\nIceberg linearizability fuzzer found {} failing seed(s) out of {total}:\n{summary}",
            failures.len()
        );
    }
    eprintln!("Iceberg linearizability fuzzer passed {total} seed(s) cleanly.");
}

/// Regression for GeeseLabs/goosedb#1118: historical `CLONE AT (VERSION => ...)` on a
/// partitioned table after any Iceberg primitive type promotion (`INT -> BIGINT`,
/// `FLOAT -> DOUBLE`, `DECIMAL(9, 2) -> DECIMAL(18, 2)`) must normalize partition tuples
/// against the cloned snapshot's schema rather than the source table's newer current schema.
#[test]
fn historical_clone_after_partition_column_type_promotion() {
    let cases = [
        (2u8, 11u8, FuzzOp::AlterWidenFloat32), // v2 Identity(flt) -> Float32 -> Float64
        (3u8, 11u8, FuzzOp::AlterWidenFloat32), // v3 Identity(flt) -> Float32 -> Float64
        (3u8, 10u8, FuzzOp::AlterWidenInt32),   // v3 Identity(val) -> Int32 -> Int64
        (3u8, 9u8, FuzzOp::AlterWidenDecimal),  // v3 Identity(dec) -> Decimal(9,2) -> (18,2)
        (3u8, 8u8, FuzzOp::AlterWidenDecimal),  // v3 Truncate(100, dec) -> Decimal(9,2) -> (18,2)
    ];
    for (idx, (format_version, part_pick, widen_op)) in cases.into_iter().enumerate() {
        let plan = HistoryPlan {
            seed: 1_118_000 + idx as u64,
            format_version,
            has_nested: false,
            backend: BackendMode::Local,
            ops: vec![
                FuzzOp::AlterAddPartition { pick: part_pick },
                FuzzOp::Insert {
                    count: 16,
                    rng_seed: 1118 + idx as u64,
                },
                widen_op,
                FuzzOp::Delete {
                    pick_seed: 17 + idx as u64,
                    max_rows: 1,
                    cow: CowMode::AlwaysMergeOnRead,
                },
                // Clone the pre-widening historical snapshot (as well as current) and verify
                // parity.
                FuzzOp::CloneCheck {
                    historical: true,
                    mutate_seed: 91 + idx as u64,
                },
                FuzzOp::CloneCheck {
                    historical: true,
                    mutate_seed: 192 + idx as u64,
                },
                FuzzOp::CloneCheck {
                    historical: false,
                    mutate_seed: 293 + idx as u64,
                },
            ],
        };
        execute_plan(&plan);
    }
}
