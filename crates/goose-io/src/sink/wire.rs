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

//! Wire serialization helpers for sink configs, driver outcomes, and commit summaries.

use serde::Deserialize;
use serde::Serialize;

use super::DriverSinkOutcome;
use super::SinkCommitSummary;
use crate::IoError;

#[derive(Serialize, Deserialize)]
#[serde(remote = "goose_ir::SinkSortField")]
struct SortFieldDef {
    name: String,
    asc: bool,
    nulls_first: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SortFieldWire(#[serde(with = "SortFieldDef")] pub goose_ir::SinkSortField);

pub(super) mod sink_format_serde {
    #[derive(serde::Serialize, serde::Deserialize)]
    enum Wire {
        Parquet,
        Iceberg,
        Jsonl,
        Csv,
        Goose,
        Memory,
        Custom(String),
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &goose_ir::SinkFormat,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let wire = match value {
            goose_ir::SinkFormat::Parquet => Wire::Parquet,
            goose_ir::SinkFormat::Iceberg => Wire::Iceberg,
            goose_ir::SinkFormat::Jsonl => Wire::Jsonl,
            goose_ir::SinkFormat::Csv => Wire::Csv,
            goose_ir::SinkFormat::Goose => Wire::Goose,
            goose_ir::SinkFormat::Memory => Wire::Memory,
            goose_ir::SinkFormat::Custom(name) => Wire::Custom(name.to_string()),
        };
        serde::Serialize::serialize(&wire, serializer)
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<goose_ir::SinkFormat, D::Error> {
        Ok(
            match <Wire as serde::Deserialize>::deserialize(deserializer)? {
                Wire::Parquet => goose_ir::SinkFormat::Parquet,
                Wire::Iceberg => goose_ir::SinkFormat::Iceberg,
                Wire::Jsonl => goose_ir::SinkFormat::Jsonl,
                Wire::Csv => goose_ir::SinkFormat::Csv,
                Wire::Goose => goose_ir::SinkFormat::Goose,
                Wire::Memory => goose_ir::SinkFormat::Memory,
                Wire::Custom(name) => goose_ir::SinkFormat::Custom(std::sync::Arc::from(name)),
            },
        )
    }
}

pub(super) mod sink_write_mode_serde {
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(remote = "goose_ir::SinkWriteMode")]
    enum SinkWriteModeDef {
        Overwrite,
        Append,
        ErrorIfExists,
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &goose_ir::SinkWriteMode,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        SinkWriteModeDef::serialize(value, serializer)
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<goose_ir::SinkWriteMode, D::Error> {
        SinkWriteModeDef::deserialize(deserializer)
    }
}

pub(super) mod iceberg_catalog_serde {
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(
        remote = "goose_ir::plan::IcebergCatalogKind",
        rename_all = "kebab-case"
    )]
    enum IcebergCatalogKindDef {
        Directory,
        #[serde(rename = "iceberg-s3", alias = "s3-cas", alias = "iceberg_s3")]
        S3Cas,
        #[serde(rename = "iceberg-rest")]
        Rest,
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(remote = "goose_ir::plan::IcebergCatalogWrite")]
    struct IcebergCatalogWriteDef {
        #[serde(default, with = "IcebergCatalogKindDef")]
        kind: goose_ir::plan::IcebergCatalogKind,
        warehouse: String,
        namespace: Vec<String>,
        name: String,
        base: Option<(String, String)>,
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(transparent)]
    struct Wire(#[serde(with = "IcebergCatalogWriteDef")] goose_ir::plan::IcebergCatalogWrite);

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &Option<goose_ir::plan::IcebergCatalogWrite>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(write) => serde::Serialize::serialize(&Wire(write.clone()), serializer),
        }
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<goose_ir::plan::IcebergCatalogWrite>, D::Error> {
        <Option<Wire> as serde::Deserialize>::deserialize(deserializer).map(|opt| opt.map(|w| w.0))
    }
}

pub(super) mod temporal_columns {
    pub(crate) fn serialize<S: serde::Serializer>(
        columns: &std::collections::BTreeMap<String, goose_ir::plan::IcebergTemporalType>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_map(columns.iter().map(|(name, ty)| (name, ty.as_str())))
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<std::collections::BTreeMap<String, goose_ir::plan::IcebergTemporalType>, D::Error>
    {
        <std::collections::BTreeMap<String, String> as serde::Deserialize>::deserialize(
            deserializer,
        )?
        .into_iter()
        .map(|(name, ty)| {
            let ty = goose_ir::plan::IcebergTemporalType::parse(&ty)
                .ok_or_else(|| serde::de::Error::custom("Invalid Iceberg temporal type"))?;
            Ok((name, ty))
        })
        .collect()
    }
}

pub(super) mod base_spec {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Wire {
        spec_id: i32,
        table_uuid: Box<str>,
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &Option<goose_ir::IcebergBaseSpec>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(spec) => serde::Serialize::serialize(
                &Wire {
                    spec_id: spec.spec_id,
                    table_uuid: spec.table_uuid.clone(),
                },
                serializer,
            ),
        }
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<goose_ir::IcebergBaseSpec>, D::Error> {
        <Option<Wire> as serde::Deserialize>::deserialize(deserializer).map(|opt| {
            opt.map(|wire| goose_ir::IcebergBaseSpec {
                spec_id: wire.spec_id,
                table_uuid: wire.table_uuid,
            })
        })
    }
}

pub(super) mod expected_snapshot {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Wrapper {
        snapshot_id: Option<i64>,
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &goose_ir::IcebergSnapshotPrecondition,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value.expected_snapshot() {
            None => serializer.serialize_none(),
            Some(snapshot_id) => serde::Serialize::serialize(&Wrapper { snapshot_id }, serializer),
        }
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<goose_ir::IcebergSnapshotPrecondition, D::Error> {
        <Option<Wrapper> as serde::Deserialize>::deserialize(deserializer).map(|opt| {
            opt.map_or(
                goose_ir::IcebergSnapshotPrecondition::Unchecked,
                |wrapper| goose_ir::IcebergSnapshotPrecondition::from_expected(wrapper.snapshot_id),
            )
        })
    }
}

/// JSON wire encoder for `DriverSinkOutcome`s (for distributed workers without `serde_json`).
pub fn encode_driver_outcomes_json(
    outcomes: &[DriverSinkOutcome],
) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(outcomes).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to encode DriverSinkOutcomes: {e}"
        )))
    })
}

/// JSON wire decoder for `DriverSinkOutcome`s.
pub fn decode_driver_outcomes_json(bytes: &[u8]) -> exn::Result<Vec<DriverSinkOutcome>, IoError> {
    serde_json::from_slice(bytes).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to decode DriverSinkOutcomes: {e}"
        )))
    })
}

/// JSON wire encoder for `SinkCommitSummary`.
pub fn encode_sink_commit_summary_json(
    summary: &SinkCommitSummary,
) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(summary).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to encode SinkCommitSummary: {e}"
        )))
    })
}

/// JSON wire decoder for `SinkCommitSummary`.
pub fn decode_sink_commit_summary_json(bytes: &[u8]) -> exn::Result<SinkCommitSummary, IoError> {
    serde_json::from_slice(bytes).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to decode SinkCommitSummary: {e}"
        )))
    })
}
