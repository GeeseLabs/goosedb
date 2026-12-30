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

//! Deterministic generated relations and the metadata that describes them.

mod modern;
mod tpch;

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use exn::Result;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::sample_bits;
use goose_vector::AlignedBuffer;
use goose_vector::CustomMorsel;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MutableBuffer;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::ScanPlanRequest;
use goose_vector::ScanPlanStats;
use goose_vector::StringViewBuilder;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::source::TableStorage;
use serde::Deserialize;
use serde::Serialize;

/// Wire format version shared with `goose-io`'s stage scan envelope.
pub const STAGE_SCAN_FORMAT_VERSION: u8 = 1;
/// Dedicated stage scan kind byte for self-contained `goose-sample` descriptors.
pub const SAMPLE_STAGE_SCAN_KIND: u8 = 2;
const STAGE_HEADER_LEN: usize = 3;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum SampleStagePayload {
    Sample {
        #[serde(flatten)]
        scan: SampleStageScan,
        // Keep the numeric field for older readers. JSON float parsing can round by one ULP.
        scale_factor_bits: Option<u64>,
    },
    SampleMetadata(SampleMetadataStageScan),
}

impl SampleStagePayload {
    fn sample(scan: SampleStageScan) -> Self {
        Self::Sample {
            scale_factor_bits: Some(scan.scale_factor.to_bits()),
            scan,
        }
    }
}

fn encode_sample_stage_scan(payload: &SampleStagePayload) -> Result<Vec<u8>, IoError> {
    let json = serde_json::to_vec(payload).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to serialize sample stage scan descriptor: {e}"
        )))
    })?;
    let json_len = u32::try_from(json.len())
        .map_err(|_| IoError::overflow("Sample stage scan JSON exceeds 4 GiB wire limit"))?;
    let mut out = Vec::with_capacity(STAGE_HEADER_LEN + 4 + json.len());
    out.extend_from_slice(&[STAGE_SCAN_FORMAT_VERSION, SAMPLE_STAGE_SCAN_KIND, 0]);
    out.extend_from_slice(&json_len.to_le_bytes());
    out.extend_from_slice(&json);
    Ok(out)
}

/// Decodes a sample stage scan body (the bytes after the 3-byte stage scan header).
pub fn decode_stage_source_body(name: &str, body: &[u8]) -> Result<Arc<dyn TableSource>, IoError> {
    let Some((len_bytes, rest)) = body.split_first_chunk::<4>() else {
        exn::bail!(IoError::data_corruption(
            "Truncated sample stage scan payload"
        ));
    };
    let json_len = u32::from_le_bytes(*len_bytes) as usize;
    if json_len != rest.len() {
        exn::bail!(IoError::data_corruption(
            "Invalid sample stage scan payload length"
        ));
    }
    let payload: SampleStagePayload = serde_json::from_slice(rest).map_err(|e| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Invalid sample stage scan JSON payload: {e}"
        )))
    })?;
    match payload {
        SampleStagePayload::Sample {
            mut scan,
            scale_factor_bits,
        } => {
            if let Some(bits) = scale_factor_bits {
                scan.scale_factor = f64::from_bits(bits);
            }
            Ok(Arc::new(SampleTableSource::from_stage(name, scan)?))
        }
        SampleStagePayload::SampleMetadata(scan) => {
            Ok(Arc::new(SampleMetadataSource::from_stage(name, scan)))
        }
    }
}

/// Decodes a full sample stage scan payload including its 3-byte stage scan header.
pub fn decode_stage_source(name: &str, payload: &[u8]) -> Result<Arc<dyn TableSource>, IoError> {
    let Some((&[version, kind, _policy], body)) = payload.split_first_chunk::<STAGE_HEADER_LEN>()
    else {
        exn::bail!(IoError::data_corruption(
            "Truncated sample stage scan header"
        ));
    };
    if version != STAGE_SCAN_FORMAT_VERSION {
        exn::bail!(IoError::data_corruption(format!(
            "Unsupported stage scan format version {version}"
        )));
    }
    if kind != SAMPLE_STAGE_SCAN_KIND {
        exn::bail!(IoError::data_corruption("Invalid sample stage scan kind"));
    }
    decode_stage_source_body(name, body)
}

pub const DEFAULT_SAMPLE_SEED: u64 = 0x5450_4348_3230_3236;
const MAX_SAMPLE_SCALE_FACTOR: f64 = 1_000.0;
const SAMPLE_URI_SCHEME: &str = "sample://";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SampleDataset {
    Tpch,
    Telemetry,
    Market,
}

impl SampleDataset {
    pub const ALL: [Self; 3] = [Self::Tpch, Self::Telemetry, Self::Market];

    pub fn parse(dataset: &str) -> Result<Self, IoError> {
        Self::ALL
            .into_iter()
            .find(|candidate| dataset.eq_ignore_ascii_case(candidate.as_str()))
            .ok_or_else(|| IoError::invalid_sql("Unknown sample dataset").into())
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tpch => "tpch",
            Self::Telemetry => "telemetry",
            Self::Market => "market",
        }
    }

    pub const fn default_sf(self) -> f64 {
        0.01
    }

    pub const fn tables(self) -> &'static [&'static str] {
        match self {
            Self::Tpch => tpch::TABLES,
            Self::Telemetry => modern::TELEMETRY_TABLES,
            Self::Market => modern::MARKET_TABLES,
        }
    }

    pub fn rows_at_sf1(self) -> u64 {
        self.tables()
            .iter()
            .map(|table| self.rows(table, 1.0))
            .sum()
    }

    pub const fn description(self) -> &'static str {
        match self {
            Self::Tpch => "Orders, customers, and suppliers for decision-support queries",
            Self::Telemetry => "Users, sessions, and events with nested telemetry attributes",
            Self::Market => "Instruments, quotes, and trades for time-series analysis",
        }
    }

    fn queries(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Tpch => tpch::QUERIES,
            Self::Telemetry => modern::TELEMETRY_QUERIES,
            Self::Market => modern::MARKET_QUERIES,
        }
    }

    fn columns(self, table: &str) -> Option<&'static [(&'static str, DataType)]> {
        match self {
            Self::Tpch => tpch::columns(table),
            Self::Telemetry | Self::Market => modern::columns(self, table),
        }
    }

    fn rows(self, table: &str, sf: f64) -> u64 {
        match self {
            Self::Tpch => tpch::row_count(table, sf),
            Self::Telemetry | Self::Market => modern::row_count(self, table, sf),
        }
    }
}

pub fn validate_scale_factor(sf: f64) -> Result<(), IoError> {
    if !(0.0..=MAX_SAMPLE_SCALE_FACTOR).contains(&sf) {
        exn::bail!(IoError::invalid_sql(
            "Sample scale factor must be finite and between 0 and 1000"
        ));
    }
    Ok(())
}

fn normalized_scale_factor(sf: f64) -> Result<f64, IoError> {
    validate_scale_factor(sf)?;
    Ok(if sf == 0.0 { 0.0 } else { sf })
}

pub fn is_sample_uri(location: &str) -> bool {
    sample_uri_path(location.trim()).is_some()
}

fn sample_uri_path(location: &str) -> Option<&str> {
    location
        .get(..SAMPLE_URI_SCHEME.len())
        .filter(|scheme| scheme.eq_ignore_ascii_case(SAMPLE_URI_SCHEME))
        .map(|_| &location[SAMPLE_URI_SCHEME.len()..])
}

pub fn lookup_sample_query(dataset: &str, query_nr: i32) -> Result<&'static str, IoError> {
    let dataset = SampleDataset::parse(dataset)?;
    dataset
        .queries()
        .get((query_nr as usize).wrapping_sub(1))
        .map(|&(_, sql)| sql)
        .ok_or_else(|| {
            IoError::invalid_sql(format!(
                "Unknown {} sample query {query_nr}",
                dataset.as_str()
            ))
            .into()
        })
}

pub fn sample_dataset_tables(dataset: &str) -> Result<&'static [&'static str], IoError> {
    Ok(SampleDataset::parse(dataset)?.tables())
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SampleMountSpec {
    pub dataset: SampleDataset,
    pub scale_factor: f64,
    pub seed: u64,
}

impl SampleMountSpec {
    pub fn for_dataset(dataset: SampleDataset) -> Self {
        Self {
            dataset,
            scale_factor: dataset.default_sf(),
            seed: DEFAULT_SAMPLE_SEED,
        }
    }

    pub fn from_uri(location: &str) -> Result<Self, IoError> {
        if sample_uri_path(location).is_none() {
            exn::bail!(IoError::invalid_sql("Expected a sample URI"));
        }
        Self::from_mount_options(location, [])
    }

    pub fn from_mount_options<'a>(
        source: &'a str,
        options: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, IoError> {
        if source.contains(char::is_whitespace) {
            exn::bail!(IoError::invalid_sql(
                "Sample mount source cannot contain whitespace"
            ));
        }
        let path = sample_uri_path(source).unwrap_or(source);
        let (name, query) = path
            .split_once('?')
            .filter(|_| sample_uri_path(source).is_some())
            .map_or((path, None), |(name, query)| (name, Some(query)));
        let dataset = SampleDataset::parse(name)?;
        let mut sf = None;
        let mut seed = None;
        let mut apply = |key: &str, value: &str| -> Result<(), IoError> {
            match key {
                "sf" | "scale_factor" if sf.is_none() => {
                    let value = value
                        .parse()
                        .map_err(|_| IoError::invalid_sql("Invalid sample scale factor"))?;
                    sf = Some(normalized_scale_factor(value)?);
                }
                "seed" if seed.is_none() => {
                    seed = Some(
                        value
                            .parse()
                            .map_err(|_| IoError::invalid_sql("Invalid sample seed"))?,
                    );
                }
                "sf" | "scale_factor" | "seed" => {
                    exn::bail!(IoError::invalid_sql("Duplicate sample mount option"));
                }
                _ => exn::bail!(IoError::invalid_sql("Unsupported sample mount option")),
            }
            Ok(())
        };
        if let Some(query) = query {
            for argument in query.split('&') {
                let (key, value) = argument
                    .split_once('=')
                    .ok_or_else(|| IoError::invalid_sql("Invalid sample mount query parameter"))?;
                apply(&key.to_ascii_lowercase(), value)?;
            }
        }
        for (key, value) in options {
            apply(key, value)?;
        }
        Ok(Self {
            dataset,
            scale_factor: sf.unwrap_or_else(|| dataset.default_sf()),
            seed: seed.unwrap_or(DEFAULT_SAMPLE_SEED),
        })
    }

    pub fn open(self, name: &str, table: &str) -> Result<SampleTableSource, IoError> {
        SampleTableSource::new(name, self.dataset, table, self.scale_factor, self.seed)
    }

    pub fn uri(self) -> String {
        format!(
            "{SAMPLE_URI_SCHEME}{}?sf={}&seed={}",
            self.dataset.as_str(),
            self.scale_factor,
            self.seed,
        )
    }
}

pub(crate) fn random(seed: u64, table_tag: u64, row: u64, col_tag: u64) -> u64 {
    let stream = sample_bits(seed ^ (table_tag << 32 | col_tag));
    sample_bits(stream.wrapping_add(row))
}

/// Scales a scale-factor-1 row count, keeping populated parent tables nonempty at every positive
/// scale factor.
pub(crate) fn scaled_rows(count_at_sf1: u64, sf: f64) -> u64 {
    if sf == 0.0 {
        0
    } else {
        ((count_at_sf1 as f64 * sf).round() as u64).max(1)
    }
}

pub(crate) fn fixed_values<T: Copy + Default + Send + Sync + 'static>(
    rows: std::ops::Range<u64>,
    mut value: impl FnMut(u64) -> T,
) -> AlignedBuffer<T> {
    let mut out = MutableBuffer::with_capacity((rows.end - rows.start) as usize);
    for row in rows {
        out.push(value(row));
    }
    out.freeze()
}

pub(crate) fn string_flat_vector(
    rows: std::ops::Range<u64>,
    mut write: impl FnMut(u64, &mut String),
) -> Result<FlatVector, IoError> {
    let mut builder = StringViewBuilder::with_capacity((rows.end - rows.start) as usize);
    let mut scratch = String::new();
    for row in rows {
        scratch.clear();
        write(row, &mut scratch);
        builder
            .try_append_str(&scratch)
            .map_err(IoError::from_vector)?;
    }
    Ok(builder.finish())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SampleStageScan {
    dataset: SampleDataset,
    table: String,
    scale_factor: f64,
    seed: u64,
}

pub struct SampleTableSource {
    rows: SampleRows,
    scan: SampleStageScan,
}

impl SampleTableSource {
    /// Exact number of rows produced by a full scan at the configured scale.
    pub fn generated_rows(&self) -> u64 {
        self.rows.len
    }

    pub fn new(
        name: &str,
        dataset: SampleDataset,
        table: &str,
        scale_factor: f64,
        seed: u64,
    ) -> Result<Self, IoError> {
        let table = dataset
            .tables()
            .iter()
            .find(|candidate| table.eq_ignore_ascii_case(candidate))
            .ok_or_else(|| IoError::table_not_found("Unknown sample table"))?;
        Self::from_stage(
            name,
            SampleStageScan {
                dataset,
                table: (*table).into(),
                scale_factor,
                seed,
            },
        )
    }

    pub(crate) fn from_stage(name: &str, mut scan: SampleStageScan) -> Result<Self, IoError> {
        scan.scale_factor = normalized_scale_factor(scan.scale_factor)?;
        let columns = scan
            .dataset
            .columns(&scan.table)
            .ok_or_else(|| IoError::table_not_found("Unknown sample table"))?;
        let rows = SampleRows::new(
            name,
            format!(
                "{SAMPLE_URI_SCHEME}{}/{}",
                scan.dataset.as_str(),
                scan.table
            ),
            columns,
            scan.dataset.rows(&scan.table, scan.scale_factor),
        );
        Ok(Self { rows, scan })
    }

    fn column(&self, index: usize, start: u64, len: usize) -> Result<Vector, IoError> {
        let SampleStageScan {
            dataset,
            table,
            scale_factor,
            seed,
        } = &self.scan;
        match dataset {
            SampleDataset::Tpch => tpch::column(table, index, *scale_factor, *seed, start, len),
            SampleDataset::Telemetry | SampleDataset::Market => {
                modern::column(*dataset, table, index, *scale_factor, *seed, start, len)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum SampleMetadataStageScan {
    TpchQueries,
    Datasets,
    Queries(Option<SampleDataset>),
}

pub struct SampleMetadataSource {
    rows: SampleRows,
    scan: SampleMetadataStageScan,
}

impl SampleMetadataSource {
    pub fn tpch_queries(name: &str) -> Self {
        Self::from_stage(name, SampleMetadataStageScan::TpchQueries)
    }

    pub fn datasets(name: &str) -> Self {
        Self::from_stage(name, SampleMetadataStageScan::Datasets)
    }

    pub fn queries(name: &str, dataset: Option<SampleDataset>) -> Self {
        Self::from_stage(name, SampleMetadataStageScan::Queries(dataset))
    }

    pub(crate) fn from_stage(name: &str, scan: SampleMetadataStageScan) -> Self {
        let columns: &[(&str, DataType)] = match scan {
            SampleMetadataStageScan::TpchQueries => {
                &[("query_nr", DataType::Int32), ("query", DataType::Utf8)]
            }
            SampleMetadataStageScan::Datasets => &[
                ("dataset", DataType::Utf8),
                ("tables", DataType::Utf8),
                ("default_sf", DataType::Float64),
                ("rows_at_sf1", DataType::Int64),
                ("description", DataType::Utf8),
            ],
            SampleMetadataStageScan::Queries(_) => &[
                ("dataset", DataType::Utf8),
                ("query_nr", DataType::Int32),
                ("title", DataType::Utf8),
                ("query", DataType::Utf8),
            ],
        };
        let (key, len) = match scan {
            SampleMetadataStageScan::TpchQueries => {
                ("tpch_queries", SampleDataset::Tpch.queries().len())
            }
            SampleMetadataStageScan::Datasets => ("sample_datasets", SampleDataset::ALL.len()),
            SampleMetadataStageScan::Queries(Some(dataset)) => {
                ("sample_queries", dataset.queries().len())
            }
            SampleMetadataStageScan::Queries(None) => (
                "sample_queries",
                SampleDataset::ALL
                    .iter()
                    .map(|dataset| dataset.queries().len())
                    .sum(),
            ),
        };
        let rows = SampleRows::new(name, key.to_owned(), columns, len as u64);
        Self { rows, scan }
    }

    fn column(&self, index: usize, start: u64, len: usize) -> Result<Vector, IoError> {
        let rows = start..start + len as u64;
        Ok(match (self.scan, index) {
            (SampleMetadataStageScan::Datasets, 0) => {
                Vector::Flat(string_flat_vector(rows, |row, out| {
                    out.push_str(SampleDataset::ALL[row as usize].as_str())
                })?)
            }
            (SampleMetadataStageScan::Datasets, 1) => {
                Vector::Flat(string_flat_vector(rows, |row, out| {
                    for (i, table) in SampleDataset::ALL[row as usize].tables().iter().enumerate() {
                        if i > 0 {
                            out.push_str(", ");
                        }
                        out.push_str(table);
                    }
                })?)
            }
            (SampleMetadataStageScan::Datasets, 2) => Vector::Flat(FlatVector::Float64 {
                values: fixed_values(rows, |row| SampleDataset::ALL[row as usize].default_sf()),
                nulls: None,
            }),
            (SampleMetadataStageScan::Datasets, 3) => Vector::Flat(FlatVector::Int64 {
                values: fixed_values(rows, |row| {
                    SampleDataset::ALL[row as usize].rows_at_sf1() as i64
                }),
                nulls: None,
            }),
            (SampleMetadataStageScan::Datasets, 4) => {
                Vector::Flat(string_flat_vector(rows, |row, out| {
                    out.push_str(SampleDataset::ALL[row as usize].description())
                })?)
            }
            (SampleMetadataStageScan::TpchQueries, 0) => Vector::Flat(FlatVector::Int32 {
                values: fixed_values(rows, |row| row as i32 + 1),
                nulls: None,
            }),
            (SampleMetadataStageScan::TpchQueries, 1) => {
                Vector::Flat(string_flat_vector(rows, |row, out| {
                    out.push_str(SampleDataset::Tpch.queries()[row as usize].1)
                })?)
            }
            (SampleMetadataStageScan::Queries(dataset), 0) => {
                Vector::Flat(string_flat_vector(rows, move |row, out| {
                    out.push_str(query_row(dataset, row as usize).0.as_str())
                })?)
            }
            (SampleMetadataStageScan::Queries(dataset), 1) => Vector::Flat(FlatVector::Int32 {
                values: fixed_values(rows, |row| query_row(dataset, row as usize).1 as i32 + 1),
                nulls: None,
            }),
            (SampleMetadataStageScan::Queries(dataset), 2) => {
                Vector::Flat(string_flat_vector(rows, move |row, out| {
                    let (dataset, query) = query_row(dataset, row as usize);
                    out.push_str(dataset.queries()[query].0);
                })?)
            }
            (SampleMetadataStageScan::Queries(dataset), 3) => {
                Vector::Flat(string_flat_vector(rows, move |row, out| {
                    let (dataset, query) = query_row(dataset, row as usize);
                    out.push_str(dataset.queries()[query].1);
                })?)
            }
            _ => exn::bail!(IoError::invalid_sql("Invalid sample metadata projection")),
        })
    }
}

fn query_row(dataset: Option<SampleDataset>, mut row: usize) -> (SampleDataset, usize) {
    if let Some(dataset) = dataset {
        return (dataset, row);
    }
    for dataset in SampleDataset::ALL {
        let len = dataset.queries().len();
        if row < len {
            return (dataset, row);
        }
        row -= len;
    }
    unreachable!("sample query row outside its scan");
}

struct SampleRows {
    name: String,
    locality: Arc<str>,
    schema: Schema,
    len: u64,
}

#[derive(Debug)]
struct SampleProjection {
    columns: Vec<usize>,
    schema: Arc<Schema>,
}

#[derive(Debug)]
struct SampleMorsel {
    offset: u64,
    len: usize,
    locality: Arc<str>,
    projection: Arc<SampleProjection>,
}

impl CustomMorsel for SampleMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.len
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.locality)
    }

    fn locality_sub_id(&self) -> u64 {
        self.offset
    }
}

impl SampleRows {
    fn new(name: &str, locality: String, columns: &[(&str, DataType)], len: u64) -> Self {
        Self {
            name: name.to_owned(),
            locality: Arc::from(locality),
            schema: Schema::new(
                columns
                    .iter()
                    .map(|(name, ty)| Field::new(*name, ty.clone(), false))
                    .collect(),
            ),
            len,
        }
    }

    fn plan(
        &self,
        projection: Option<&[usize]>,
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let columns =
            projection.map_or_else(|| (0..self.schema.len()).collect(), <[usize]>::to_vec);
        let schema = self
            .schema
            .project(&columns)
            .map_err(|_| IoError::invalid_sql("Invalid sample projection"))?;
        let projection = Arc::new(SampleProjection {
            columns,
            schema: Arc::new(schema),
        });
        let width = (morsel_size.max(1) as u64).max(self.len.div_ceil(4096));
        let mut offset = 0;
        let mut morsels = Vec::new();
        while offset < self.len {
            let len = width.min(self.len - offset);
            morsels.push(IoMorsel::custom(SampleMorsel {
                offset,
                len: usize::try_from(len)
                    .map_err(|_| IoError::overflow("Sample split exceeds addressable size"))?,
                locality: self.locality.clone(),
                projection: projection.clone(),
            }));
            offset += len;
        }
        Ok((morsels, ScanPlanStats::default()))
    }
}

fn read_sample(
    morsel: &IoMorsel,
    batch_size: usize,
    max_window_bytes: usize,
    mut column: impl FnMut(usize, u64, usize) -> Result<Vector, IoError>,
    on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
) -> Result<(), IoError> {
    let morsel = morsel
        .downcast_custom::<SampleMorsel>()
        .ok_or_else(|| IoError::data_corruption("Expected a sample morsel"))?;
    let SampleProjection { columns, schema } = morsel.projection.as_ref();
    let size = batch_size
        .max(1)
        .min((max_window_bytes / schema.nominal_row_bytes()).max(1));
    let budget = ScanByteBudget::current();
    let cancelled = budget.read_cancellation();
    let deadline = QueryDeadline::current();
    for offset in (0..morsel.len).step_by(size) {
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(IoError::new(
                ErrorCode::Timeout,
                "Sample scan deadline exceeded"
            ));
        }
        if cancelled.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            exn::bail!(IoError::new(ErrorCode::Cancelled, "Sample scan cancelled"));
        }
        let len = size.min(morsel.len - offset);
        let start = morsel.offset + offset as u64;
        let vectors = columns
            .iter()
            .map(|&index| column(index, start, len))
            .collect::<Result<_, _>>()?;
        let batch =
            RowVector::new_with_rows(schema.clone(), vectors, len).map_err(IoError::from_vector)?;
        budget.charge(batch.decoded_bytes())?;
        if !on_batch(batch)? {
            break;
        }
    }
    Ok(())
}

macro_rules! sample_source {
    ($source:ty, $wire:ident) => {
        impl TableSource for $source {
            fn storage(&self) -> TableStorage<'_> {
                TableStorage::Sample
            }

            fn as_any(&self) -> &dyn Any {
                self
            }
            fn name(&self) -> &str {
                &self.rows.name
            }
            fn schema(&self) -> &Schema {
                &self.rows.schema
            }

            fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
                let field = self.rows.schema.field_by_name(name)?;
                Some(goose_ir::ColumnStatistics {
                    null_count: (!field.nullable).then_some(0),
                    ..Default::default()
                })
            }

            fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
                let ty = &self.rows.schema.fields.get(index)?.data_type;
                (!ty.is_variable_width())
                    .then(|| self.rows.len.saturating_mul(ty.nominal_byte_width() as u64))
            }

            fn estimated_size_bytes(&self) -> Option<u64> {
                Some(
                    self.rows
                        .len
                        .saturating_mul(self.rows.schema.nominal_row_bytes() as u64),
                )
            }

            fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
                Some(goose_ir::stats::Estimate::Exact {
                    value: self.rows.len,
                    source: goose_ir::stats::Provenance::GeneratedRows,
                })
            }

            fn supports_distributed_scan(&self) -> bool {
                true
            }

            fn encode_stage_source(&self, _filters: &[Expr]) -> Result<Option<Vec<u8>>, IoError> {
                Ok(Some(encode_sample_stage_scan(&SampleStagePayload::$wire(
                    self.scan.to_owned(),
                ))?))
            }

            fn plan_morsels(
                &self,
                req: ScanPlanRequest<'_>,
            ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
                self.rows.plan(req.projection, req.morsel_size)
            }

            fn read_morsel(
                &self,
                morsel: &IoMorsel,
                batch_size: usize,
            ) -> Result<Vec<RowVector>, IoError> {
                let mut batches = Vec::new();
                self.read_morsel_streaming(morsel, batch_size, usize::MAX, &mut |batch| {
                    batches.push(batch);
                    Ok(true)
                })?;
                Ok(batches)
            }

            fn read_morsel_streaming(
                &self,
                morsel: &IoMorsel,
                batch_size: usize,
                max_window_bytes: usize,
                on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
            ) -> Result<(), IoError> {
                read_sample(
                    morsel,
                    batch_size,
                    max_window_bytes,
                    |index, start, len| self.column(index, start, len),
                    on_batch,
                )
            }
        }
    };
}

sample_source!(SampleTableSource, sample);
sample_source!(SampleMetadataSource, SampleMetadata);

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub use tpch::order_line_ranges;
