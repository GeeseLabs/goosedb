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

use std::any::Any;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_io::ByteRange;
use goose_io::CacheHint;
use goose_io::CachedObjectReader;
use goose_io::CustomMorsel;
use goose_io::HttpUrlPolicy;
use goose_io::IoError;
use goose_io::IoMorsel;
use goose_io::ScanPlanStats;
use goose_io::TableSource;
use goose_io::WireGrantEntry;
use goose_io::encode_custom_stage_source;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::FormatDriver;
use goose_lakehouse::FormatOpenContext;
use goose_lakehouse::FormatSinkDestination;
use goose_lakehouse::FormatSinkPart;
use goose_lakehouse::FormatSinkWriter;
use goose_lakehouse::FormatStageContext;
use goose_lakehouse::SinkCommitSummary;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::commit_custom_local_directory;
use goose_lakehouse::commit_custom_single_file;
use goose_lakehouse::format_spi::ColumnStats;
use goose_lakehouse::format_spi::can_prune_with_filters;
use goose_lakehouse::sink::StagedDataFile;
use goose_vector::RowVector;
use goose_vector::Vector;

const MAGIC: &[u8; 8] = b"BCOL0001";
const CELL_BYTES: usize = 9;
const MAX_FOOTER_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Default)]
pub struct BcolDriver {
    pub opens: AtomicUsize,
    pub decodes: AtomicUsize,
    pub writes: AtomicUsize,
    pub commits: AtomicUsize,
    pub last_open_options: Mutex<BTreeMap<String, String>>,
    pub last_write_options: Mutex<BTreeMap<String, String>>,
    pub last_commit_options: Mutex<BTreeMap<String, String>>,
}

impl FormatDriver for BcolDriver {
    fn name(&self) -> &str {
        "bcol"
    }

    fn extensions(&self) -> &[&str] {
        &["bcol", "parquet"]
    }

    fn magic_probe_len(&self) -> usize {
        MAGIC.len()
    }

    fn matches_location(&self, location: &str, magic: Option<&[u8]>) -> bool {
        magic.map_or_else(
            || {
                location.split(['?', '#']).next().is_some_and(|path| {
                    path.to_ascii_lowercase().ends_with(".bcol")
                        || path.to_ascii_lowercase().ends_with(".parquet")
                })
            },
            |bytes| bytes == MAGIC,
        )
    }

    fn open_table(
        &self,
        ctx: &FormatOpenContext<'_>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        self.last_open_options
            .lock()
            .unwrap()
            .clone_from(ctx.options);
        let location = ctx
            .options
            .get("redirect")
            .map_or(ctx.location, String::as_str);
        ctx.location_policy().check_read_path(location)?;
        if !goose_io::is_remote_uri(location) {
            let path = goose_io::local_path_from_location(location)?;
            if path.is_dir() {
                return Ok(Arc::new(BcolDirectory::open(ctx, &path)?));
            }
        }
        let reader = ctx.open_cached_reader_at(location)?;
        Ok(Arc::new(BcolSource::open(
            ctx.name,
            location,
            reader,
            ctx.location_policy().http,
            ctx.storage_credentials_wire(),
        )?))
    }

    fn decode_stage_source(
        &self,
        payload: &[u8],
        ctx: &FormatStageContext<'_>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        self.decodes.fetch_add(1, Ordering::Relaxed);
        let location = ctx
            .location
            .ok_or_else(|| corrupt("Missing BCOL location"))?;
        let reader = ctx.open_cached_reader(location)?;
        let mut data = payload;
        let data_end = number(&mut data)?;
        let (schema, groups) = decode_footer(data, data_end)?;
        if !schema.same_layout(ctx.schema) {
            exn::bail!(corrupt("BCOL stage schema mismatch"));
        }
        Ok(Arc::new(BcolSource {
            name: ctx.name.into(),
            location: location.into(),
            reader,
            schema,
            groups,
            data_end,
            http: ctx.location_policy().http,
            credentials: ctx.storage_credentials_wire(),
        }))
    }

    fn create_sink_writer(
        &self,
        config: &SinkConfig,
        schema: &Schema,
        destination: FormatSinkDestination<'_>,
    ) -> exn::Result<Box<dyn FormatSinkWriter>, IoError> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.last_write_options
            .lock()
            .unwrap()
            .clone_from(&config.custom_options);
        let mut writer = BcolWriter::new(schema, destination)?;
        writer.panic_on_write = config
            .custom_options
            .get("panic")
            .is_some_and(|mode| mode == "write");
        Ok(Box::new(writer))
    }

    fn commit_sink(
        &self,
        config: &SinkConfig,
        schema: &Schema,
        files: Vec<StagedDataFile>,
    ) -> exn::Result<SinkCommitSummary, IoError> {
        self.commits.fetch_add(1, Ordering::Relaxed);
        self.last_commit_options
            .lock()
            .unwrap()
            .clone_from(&config.custom_options);
        assert!(
            config
                .custom_options
                .get("panic")
                .is_none_or(|mode| mode != "commit"),
            "fixture panic after staging"
        );
        let empty = || encode_file(schema, &[]);
        if config.is_single_file_target() {
            commit_custom_single_file(config, files, empty)
        } else {
            commit_custom_local_directory(config, files, empty)
        }
    }
}

#[derive(Debug, Clone)]
struct Column {
    range: ByteRange,
    min: i64,
    max: i64,
    nulls: usize,
}

impl Column {
    fn stats(&self, rows: usize) -> Option<ColumnStats> {
        (self.nulls < rows).then_some(ColumnStats {
            min: Some(ScalarValue::Int64(self.min)),
            max: Some(ScalarValue::Int64(self.max)),
            null_count: Some(self.nulls as u64),
            nan_count: None,
        })
    }
}

#[derive(Debug, Clone)]
struct Group {
    rows: usize,
    columns: Vec<Column>,
}

enum Destination {
    Local(File),
    Remote(Vec<u8>),
}

struct BcolWriter {
    schema: Schema,
    groups: Vec<Group>,
    output: Destination,
    total_rows: u64,
    bytes: u64,
    panic_on_write: bool,
}

fn corrupt(message: &str) -> IoError {
    IoError::data_corruption(message)
}

fn io_failure(error: std::io::Error) -> IoError {
    IoError::transport(format!("BCOL fixture write failed: {error}"))
}

impl BcolWriter {
    fn new(schema: &Schema, destination: FormatSinkDestination<'_>) -> exn::Result<Self, IoError> {
        if schema
            .fields()
            .iter()
            .any(|field| field.data_type != DataType::Int64)
        {
            exn::bail!(IoError::invalid_sql("BCOL fixture supports Int64 columns"));
        }
        let output = match destination {
            FormatSinkDestination::Local(path) => Destination::Local(
                File::options()
                    .create_new(true)
                    .write(true)
                    .open(path)
                    .map_err(io_failure)?,
            ),
            FormatSinkDestination::Remote => Destination::Remote(Vec::new()),
        };
        let mut writer = Self {
            schema: schema.clone(),
            groups: Vec::new(),
            output,
            total_rows: 0,
            bytes: 0,
            panic_on_write: false,
        };
        writer.write(MAGIC)?;
        Ok(writer)
    }

    fn write(&mut self, bytes: &[u8]) -> exn::Result<(), IoError> {
        match &mut self.output {
            Destination::Local(file) => file.write_all(bytes).map_err(io_failure)?,
            Destination::Remote(out) => out.extend_from_slice(bytes),
        }
        self.bytes += bytes.len() as u64;
        Ok(())
    }

    fn finish_file(mut self) -> exn::Result<FormatSinkPart, IoError> {
        let footer = encode_footer(&self.schema, self.groups.iter())?;
        self.write(&footer)?;
        self.write(&(footer.len() as u64).to_le_bytes())?;
        let remote_data = match self.output {
            Destination::Local(mut file) => {
                file.flush().map_err(io_failure)?;
                None
            }
            Destination::Remote(bytes) => Some(bytes),
        };
        Ok(FormatSinkPart {
            rows_written: self.total_rows,
            bytes_written: self.bytes,
            custom_meta_json: Some(format!("{{\"row_groups\":{}}}", self.groups.len())),
            remote_data,
        })
    }
}

impl FormatSinkWriter for BcolWriter {
    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        assert!(!self.panic_on_write, "fixture panic while writing");
        let rows = batch.num_rows;
        let mut columns = Vec::new();
        for vector in &batch.columns {
            let mut stat = Column {
                range: ByteRange::new(self.bytes, rows * CELL_BYTES),
                min: i64::MAX,
                max: i64::MIN,
                nulls: 0,
            };
            let mut current = Vec::with_capacity(stat.range.len);
            for row in 0..rows {
                let value = match vector.get_scalar(row) {
                    ScalarValue::Int64(value) => {
                        stat.min = stat.min.min(value);
                        stat.max = stat.max.max(value);
                        current.push(1);
                        value
                    }
                    ScalarValue::Null(_) => {
                        stat.nulls += 1;
                        current.push(0);
                        0
                    }
                    _ => exn::bail!(corrupt("BCOL writer schema mismatch")),
                };
                current.extend_from_slice(&value.to_le_bytes());
            }
            self.write(&current)?;
            columns.push(stat);
        }
        self.groups.push(Group { rows, columns });
        self.total_rows += rows as u64;
        Ok(())
    }

    fn estimated_bytes_written(&self) -> u64 {
        self.bytes
    }

    fn finish(self: Box<Self>) -> exn::Result<FormatSinkPart, IoError> {
        self.finish_file()
    }
}

pub fn encode_file(schema: &Schema, batches: &[RowVector]) -> exn::Result<Vec<u8>, IoError> {
    let mut writer = BcolWriter::new(schema, FormatSinkDestination::Remote)?;
    for batch in batches {
        writer.write_batch(batch)?;
    }
    writer
        .finish_file()?
        .remote_data
        .ok_or_else(|| corrupt("Missing BCOL fixture bytes").into())
}

fn encode_footer<'a>(
    schema: &Schema,
    groups: impl ExactSizeIterator<Item = &'a Group>,
) -> exn::Result<Vec<u8>, IoError> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(schema.len() as u64).to_le_bytes());
    for field in schema.fields() {
        bytes.extend_from_slice(&(field.name.len() as u64).to_le_bytes());
        bytes.extend_from_slice(field.name.as_bytes());
        bytes.push(u8::from(field.nullable));
    }
    bytes.extend_from_slice(&(groups.len() as u64).to_le_bytes());
    for group in groups {
        bytes.extend_from_slice(&(group.rows as u64).to_le_bytes());
        for column in &group.columns {
            bytes.extend_from_slice(&column.range.start.to_le_bytes());
            bytes.extend_from_slice(&(column.range.len as u64).to_le_bytes());
            bytes.extend_from_slice(&column.min.to_le_bytes());
            bytes.extend_from_slice(&column.max.to_le_bytes());
            bytes.extend_from_slice(&(column.nulls as u64).to_le_bytes());
        }
    }
    if bytes.len() > MAX_FOOTER_BYTES {
        exn::bail!(corrupt("BCOL footer exceeds fixture limit"));
    }
    Ok(bytes)
}

fn take<'a>(bytes: &mut &'a [u8], len: usize) -> exn::Result<&'a [u8], IoError> {
    let (head, tail) = bytes
        .split_at_checked(len)
        .ok_or_else(|| corrupt("Truncated BCOL data"))?;
    *bytes = tail;
    Ok(head)
}

fn number(bytes: &mut &[u8]) -> exn::Result<u64, IoError> {
    Ok(u64::from_le_bytes(take(bytes, 8)?.try_into().unwrap()))
}

fn size(bytes: &mut &[u8], maximum: usize) -> exn::Result<usize, IoError> {
    usize::try_from(number(bytes)?)
        .ok()
        .filter(|&n| n <= maximum)
        .ok_or_else(|| corrupt("BCOL length exceeds its bound").into())
}

fn decode_footer(mut bytes: &[u8], data_end: u64) -> exn::Result<(Schema, Vec<Group>), IoError> {
    let columns = size(&mut bytes, 64)?;
    let mut fields = Vec::with_capacity(columns);
    for _ in 0..columns {
        let len = size(&mut bytes, 4_096)?;
        let name = std::str::from_utf8(take(&mut bytes, len)?)
            .map_err(|_| corrupt("Invalid BCOL column name"))?;
        let nullable = match take(&mut bytes, 1)? {
            [0] => false,
            [1] => true,
            _ => exn::bail!(corrupt("Invalid BCOL nullability")),
        };
        fields.push(Field::new(name, DataType::Int64, nullable));
    }
    let bytes_per_group = 8 + columns * 40;
    let count = size(&mut bytes, MAX_FOOTER_BYTES / bytes_per_group)?;
    if count > bytes.len() / bytes_per_group {
        exn::bail!(corrupt("Truncated BCOL group index"));
    }
    let mut groups = Vec::with_capacity(count);
    let mut previous_end = MAGIC.len() as u64;
    for _ in 0..count {
        let rows = size(&mut bytes, MAX_FOOTER_BYTES)?;
        let mut chunks = Vec::with_capacity(columns);
        for _ in 0..columns {
            let start = number(&mut bytes)?;
            let len = size(&mut bytes, rows * CELL_BYTES)?;
            let min = number(&mut bytes)? as i64;
            let max = number(&mut bytes)? as i64;
            let nulls = size(&mut bytes, rows)?;
            let range = ByteRange::new(start, len);
            if start < previous_end
                || len != rows * CELL_BYTES
                || range.end().is_none_or(|end| end > data_end)
                || (nulls < rows && min > max)
            {
                exn::bail!(corrupt("Invalid BCOL column range or statistics"));
            }
            previous_end = range.end().unwrap();
            chunks.push(Column {
                range,
                min,
                max,
                nulls,
            });
        }
        groups.push(Group {
            rows,
            columns: chunks,
        });
    }
    if !bytes.is_empty() {
        exn::bail!(corrupt("Unexpected BCOL footer bytes"));
    }
    Ok((Schema::new(fields), groups))
}

pub struct BcolSource {
    name: String,
    location: String,
    reader: CachedObjectReader,
    schema: Schema,
    groups: Vec<Group>,
    data_end: u64,
    http: HttpUrlPolicy,
    credentials: Vec<WireGrantEntry>,
}

impl BcolSource {
    pub fn open(
        name: &str,
        location: &str,
        reader: CachedObjectReader,
        http: HttpUrlPolicy,
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Self, IoError> {
        let len = reader.file_len_sync()?;
        if len < 16
            || reader
                .read_range_with_hint_sync(0, MAGIC.len(), CacheHint::HotMetadata)?
                .as_ref()
                != MAGIC
        {
            exn::bail!(corrupt("Invalid BCOL file header"));
        }
        let tail = reader.read_range_with_hint_sync(len - 8, 8, CacheHint::HotMetadata)?;
        let footer_len = size(&mut tail.as_ref(), MAX_FOOTER_BYTES)?;
        let data_end = len
            .checked_sub(8 + footer_len as u64)
            .filter(|&end| end >= MAGIC.len() as u64)
            .ok_or_else(|| corrupt("Invalid BCOL footer position"))?;
        let footer =
            reader.read_range_with_hint_sync(data_end, footer_len, CacheHint::HotMetadata)?;
        let (schema, groups) = decode_footer(&footer, data_end)?;
        Ok(Self {
            name: name.into(),
            location: location.into(),
            reader,
            schema,
            groups,
            data_end,
            http,
            credentials,
        })
    }

    fn prunes(&self, group: &Group, filters: &[Expr]) -> bool {
        let stats: Vec<_> = group
            .columns
            .iter()
            .map(|column| column.stats(group.rows))
            .collect();
        can_prune_with_filters(filters, &self.schema, &stats)
    }
}

#[derive(Debug)]
struct Split {
    rows: usize,
    projection: Vec<usize>,
    ranges: Vec<ByteRange>,
}

impl CustomMorsel for Split {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn estimated_rows(&self) -> usize {
        self.rows
    }
}

impl TableSource for BcolSource {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.data_end)
    }
    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: self.groups.iter().map(|group| group.rows as u64).sum(),
            source: goose_ir::stats::Provenance::Unspecified,
        })
    }
    fn storage_credentials_wire(&self) -> Vec<WireGrantEntry> {
        self.credentials.clone()
    }
    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        let groups: Vec<_> = self
            .groups
            .iter()
            .filter(|group| !self.prunes(group, filters))
            .collect();
        let mut payload = self.data_end.to_le_bytes().to_vec();
        payload.extend(encode_footer(&self.schema, groups.into_iter())?);
        Ok(Some(encode_custom_stage_source(
            "bcol",
            Some(&self.location),
            &payload,
            self.http,
        )?))
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let projection = req
            .projection
            .map_or_else(|| (0..self.schema.len()).collect(), <[usize]>::to_vec);
        let mut stats = ScanPlanStats {
            total_files: 1,
            total_row_groups: self.groups.len(),
            ..Default::default()
        };
        let mut morsels = Vec::new();
        for group in &self.groups {
            if self.prunes(group, req.filters) {
                stats.pruned_row_groups += 1;
                continue;
            }
            let ranges: Vec<_> = projection
                .iter()
                .map(|&index| {
                    group
                        .columns
                        .get(index)
                        .map(|column| column.range)
                        .ok_or_else(|| corrupt("Invalid BCOL scan projection"))
                })
                .collect::<Result<_, _>>()?;
            stats.bytes_scanned += ranges.iter().map(|range| range.len as u64).sum::<u64>();
            morsels.push(IoMorsel::custom(Split {
                rows: group.rows,
                projection: projection.clone(),
                ranges,
            }));
        }
        Ok((morsels, stats))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let split = morsel
            .downcast_custom::<Split>()
            .ok_or_else(|| corrupt("Expected a BCOL split"))?;
        let chunks = self.reader.read_ranges_sync(&split.ranges)?;
        let schema = Arc::new(
            self.schema
                .project(&split.projection)
                .map_err(IoError::from)?,
        );
        let chunk_rows = batch_size.max(1);
        let mut result = Vec::new();
        for start in (0..split.rows).step_by(chunk_rows) {
            let rows = chunk_rows.min(split.rows - start);
            let columns = chunks
                .iter()
                .map(|chunk| {
                    let values = chunk[start * CELL_BYTES..(start + rows) * CELL_BYTES]
                        .as_chunks::<CELL_BYTES>()
                        .0
                        .iter()
                        .map(|cell| match cell[0] {
                            0 => Ok(ScalarValue::Null(DataType::Int64)),
                            1 => Ok(ScalarValue::Int64(i64::from_le_bytes(
                                cell[1..].try_into().unwrap(),
                            ))),
                            _ => Err(corrupt("Invalid BCOL presence marker")),
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    Vector::from_scalars(&DataType::Int64, &values).map_err(IoError::from_vector)
                })
                .collect::<exn::Result<Vec<_>, IoError>>()?;
            let batch = RowVector::new_with_rows(Arc::clone(&schema), columns, rows)
                .map_err(IoError::from_vector)?;
            result.push(batch);
        }
        Ok(result)
    }
}

struct BcolDirectory {
    name: String,
    files: Vec<BcolSource>,
}

impl BcolDirectory {
    fn open(ctx: &FormatOpenContext<'_>, root: &Path) -> exn::Result<Self, IoError> {
        let mut locations = Vec::<PathBuf>::new();
        let mut dirs = vec![root.to_owned()];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir)
                .map_err(|error| goose_io::local_access_error(&dir, error))?
            {
                let entry = entry.map_err(|error| goose_io::local_access_error(&dir, error))?;
                let path = entry.path();
                let ty = entry
                    .file_type()
                    .map_err(|error| goose_io::local_access_error(&path, error))?;
                if ty.is_dir() {
                    dirs.push(path);
                } else if ty.is_file()
                    && path
                        .extension()
                        .and_then(|ext| ext.to_str())
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("bcol"))
                {
                    locations.push(path);
                }
            }
        }
        locations.sort_unstable();
        let mut files: Vec<BcolSource> = Vec::with_capacity(locations.len());
        for path in locations {
            let location = path
                .to_str()
                .ok_or_else(|| corrupt("Invalid BCOL part path"))?;
            let source = BcolSource::open(
                ctx.name,
                location,
                ctx.open_cached_reader_at(location)?,
                ctx.location_policy().http,
                ctx.storage_credentials_wire(),
            )?;
            if files
                .first()
                .is_some_and(|first| !first.schema.same_layout(&source.schema))
            {
                exn::bail!(corrupt("Inconsistent BCOL part schemas"));
            }
            files.push(source);
        }
        if files.is_empty() {
            exn::bail!(IoError::table_not_found("No BCOL files in dataset"));
        }
        Ok(Self {
            name: ctx.name.into(),
            files,
        })
    }
}

#[derive(Debug)]
struct DirectorySplit {
    file: usize,
    morsel: IoMorsel,
}

impl CustomMorsel for DirectorySplit {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.morsel.estimated_rows()
    }
}

impl TableSource for BcolDirectory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        self.files[0].schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.files
            .iter()
            .map(TableSource::estimated_size_bytes)
            .sum()
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.files
            .iter()
            .map(|f| {
                f.estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value)
            })
            .sum::<Option<u64>>()
            .map(|value| goose_ir::stats::Estimate::Exact {
                value,
                source: goose_ir::stats::Provenance::Unspecified,
            })
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut morsels = Vec::new();
        let mut stats = ScanPlanStats::default();
        for (file, source) in self.files.iter().enumerate() {
            let (file_morsels, file_stats) = source.plan_morsels(req)?;
            stats.total_files += file_stats.total_files;
            stats.pruned_files += file_stats.pruned_files;
            stats.total_row_groups += file_stats.total_row_groups;
            stats.pruned_row_groups += file_stats.pruned_row_groups;
            stats.bytes_scanned += file_stats.bytes_scanned;
            morsels.extend(
                file_morsels
                    .into_iter()
                    .map(|morsel| IoMorsel::custom(DirectorySplit { file, morsel })),
            );
        }
        Ok((morsels, stats))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let split = morsel
            .downcast_custom::<DirectorySplit>()
            .ok_or_else(|| corrupt("Expected a BCOL directory split"))?;
        self.files[split.file].read_morsel(&split.morsel, batch_size)
    }
}

pub fn dataset(groups: usize, rows: usize) -> (Schema, Vec<RowVector>) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, true),
        Field::new("extra", DataType::Int64, false),
    ]);
    let batches = (0..groups)
        .map(|group| {
            let first = (group * rows) as i64;
            let ids: Vec<_> = (first..first + rows as i64)
                .map(ScalarValue::Int64)
                .collect();
            let values: Vec<_> = (first..first + rows as i64)
                .map(|value| {
                    if value % 7 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(-value)
                    }
                })
                .collect();
            let extra: Vec<_> = (first..first + rows as i64)
                .map(|value| ScalarValue::Int64(value * 3))
                .collect();
            let columns = [ids, values, extra]
                .iter()
                .map(|values| Vector::from_scalars(&DataType::Int64, values).unwrap())
                .collect();
            RowVector::new(Arc::new(schema.clone()), columns).unwrap()
        })
        .collect();
    (schema, batches)
}
