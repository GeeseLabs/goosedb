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

use crate::IoError;
use crate::sink::DriverSinkOutcome;
use crate::sink::SinkCommitSummary;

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

pub(crate) mod sink_format_serde {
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

pub(crate) mod sink_write_mode_serde {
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

pub(crate) mod iceberg_catalog_serde {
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

pub(crate) mod temporal_columns {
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

pub(crate) mod base_spec {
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

pub(crate) mod cas_generic_catalog_serde {
    use std::collections::BTreeMap;

    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(remote = "goose_ir::CasGenericCatalogBase")]
    struct CasGenericCatalogBaseDef {
        etag: String,
        table_uuid: String,
        format: String,
        #[serde(default)]
        properties: BTreeMap<String, String>,
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(transparent)]
    struct BaseWire(#[serde(with = "CasGenericCatalogBaseDef")] goose_ir::CasGenericCatalogBase);

    #[derive(serde::Serialize, serde::Deserialize)]
    struct CasGenericCatalogWriteWire {
        warehouse: String,
        namespace: Vec<String>,
        name: String,
        base: Option<BaseWire>,
        #[serde(default)]
        is_dml_write: bool,
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &Option<goose_ir::CasGenericCatalogWrite>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(write) => serde::Serialize::serialize(
                &CasGenericCatalogWriteWire {
                    warehouse: write.warehouse.clone(),
                    namespace: write.namespace.clone(),
                    name: write.name.clone(),
                    base: write.base.clone().map(BaseWire),
                    is_dml_write: write.is_dml_write,
                },
                serializer,
            ),
        }
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<goose_ir::CasGenericCatalogWrite>, D::Error> {
        <Option<CasGenericCatalogWriteWire> as serde::Deserialize>::deserialize(deserializer).map(
            |opt| {
                opt.map(|w| goose_ir::CasGenericCatalogWrite {
                    warehouse: w.warehouse,
                    namespace: w.namespace,
                    name: w.name,
                    base: w.base.map(|b| b.0),
                    is_dml_write: w.is_dml_write,
                })
            },
        )
    }
}

pub(crate) mod expected_version {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Wrapper {
        #[serde(alias = "snapshot_id")]
        version: Option<i64>,
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &goose_ir::CommitPrecondition,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value.expected_version() {
            None => serializer.serialize_none(),
            Some(version) => serde::Serialize::serialize(&Wrapper { version }, serializer),
        }
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<goose_ir::CommitPrecondition, D::Error> {
        <Option<Wrapper> as serde::Deserialize>::deserialize(deserializer).map(|opt| {
            opt.map_or(goose_ir::CommitPrecondition::Unchecked, |wrapper| {
                goose_ir::CommitPrecondition::from_expected(wrapper.version)
            })
        })
    }
}

pub(crate) mod csv_sink_options_serde {
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(remote = "goose_ir::CsvSinkOptions")]
    struct CsvSinkOptionsDef {
        delimiter: u8,
        header: bool,
        quote: u8,
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &goose_ir::CsvSinkOptions,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        CsvSinkOptionsDef::serialize(value, serializer)
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<goose_ir::CsvSinkOptions, D::Error> {
        let csv = CsvSinkOptionsDef::deserialize(deserializer)?;
        csv.validate().map_err(serde::de::Error::custom)?;
        Ok(csv)
    }
}

pub(crate) mod iceberg_data_format_serde {
    pub(crate) fn serialize<S: serde::Serializer>(
        value: &Option<goose_ir::IcebergDataFormat>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(format) => serializer.serialize_some(format.as_str()),
        }
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<goose_ir::IcebergDataFormat>, D::Error> {
        <Option<String> as serde::Deserialize>::deserialize(deserializer)?
            .map(|raw| {
                goose_ir::IcebergDataFormat::from_str_name(&raw).map_err(serde::de::Error::custom)
            })
            .transpose()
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
