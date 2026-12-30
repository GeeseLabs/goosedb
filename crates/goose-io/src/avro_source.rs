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

//! Native Apache Avro Object Container File (OCF) table source.
//!
//! Supports `null`, `deflate`, `snappy`, and `zstandard` codecs, primitive and logical
//! types (`date`, `timestamp-millis`, `timestamp-micros`, `local-timestamp-millis`,
//! `local-timestamp-micros`, `decimal`, `uuid`), nullable unions, and complex types
//! (`record`, `array`, `map`, multi-branch `union`) projected into `Variant`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::source::TableStorage;
use parking_lot::Mutex;

use crate::CachedObjectReader;
use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::glob_hive;
use crate::opendal_store::uri::is_remote_uri;
use crate::table_source::CustomMorsel;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

const AVRO_MAGIC: &[u8; 4] = b"Obj\x01";
const SYNC_MARKER_LEN: usize = 16;
const MAX_DECOMPRESSED_BLOCK_BYTES: usize = 256 * 1024 * 1024;
const MAX_HEADER_BYTES: u64 = 16 * 1024 * 1024;
const SPLIT_BYTES: u64 = 2 * 1024 * 1024;
const MAX_SCHEMA_DEPTH: usize = 64;
const MAX_EXPANDED_SCHEMA_NODES: usize = 1 << 20;
const MAX_ZERO_WIDTH_RECORDS_PER_BLOCK: u64 = 1_048_576;
const MAX_ZERO_WIDTH_RECORDS_PER_FILE: u64 = 4_194_304;
const MAX_JSON_ZERO_WIDTH_ITEMS_PER_BLOCK: usize = 1_048_576;

mod decode;
mod schema;

use decode::RangeCursor;
use decode::decode_scalar;
use decode::decompress_block;
use decode::parse_ocf_header;
use schema::AvroFileHeader;
use schema::ByteCursor;

#[derive(Debug)]
struct AvroFile {
    reader: CachedObjectReader,
    length: u64,
    header: AvroFileHeader,
}

impl AvroFile {
    fn open(location: &str, credentials: &StorageCredentials) -> exn::Result<Self, IoError> {
        let reader = CachedObjectReader::open(location, credentials.clone())?;
        let metadata = reader.file_metadata_sync()?;
        let reader = reader
            .with_pinned_metadata(metadata)
            .without_scan_byte_budget();
        let mut cur = RangeCursor::new(&reader, 0, metadata.length.min(MAX_HEADER_BYTES), 8192);
        let header = parse_ocf_header(&mut cur)?;
        Ok(Self {
            reader,
            length: metadata.length,
            header,
        })
    }
}

/// Table source backed by one or more Apache Avro Object Container Files (`.avro`).
pub struct AvroTableSource {
    name: String,
    locations: Vec<String>,
    sizes: Vec<u64>,
    first: Arc<AvroFile>,
    schema: Schema,
    scan_schema: Schema,
    include_filename: bool,
    credentials: StorageCredentials,
}

impl AvroTableSource {
    /// Opens one or more Avro files (local paths, globs, directories, or remote URIs).
    pub fn open_locations(
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: StorageCredentials,
        include_filename: bool,
    ) -> exn::Result<Self, IoError> {
        let mut listed_sizes = HashMap::new();
        let expanded = glob_hive::expand_with_listed_sizes(
            &locations,
            &credentials,
            Some(glob_hive::is_avro_extension),
            Some(&mut listed_sizes),
        )?;
        if expanded.is_empty() {
            exn::bail!(IoError::table_not_found("No Avro files matched location"));
        }
        let uris: Vec<String> = expanded.iter().map(|f| f.uri.clone()).collect();
        let mut sizes: Vec<u64> = uris
            .iter()
            .map(|u| listed_sizes.get(u).copied().unwrap_or(0))
            .collect();

        let first = Arc::new(AvroFile::open(&uris[0], &credentials)?);
        sizes[0] = first.length;
        let header = &first.header;

        let multi_file = uris.len() > 1;
        let mut fields: Vec<Field> = header
            .fields
            .iter()
            .map(|f| {
                let (dt, nullable) = f.ty.to_goose_type();
                Field::new(f.name.clone(), dt, nullable || multi_file)
            })
            .collect();
        let has_filename_col = fields
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case("filename"));
        let mut scan_fields = fields.clone();
        if !has_filename_col {
            let filename_field = Field::new("filename", DataType::Utf8, false);
            scan_fields.push(filename_field.clone());
            if include_filename {
                fields.push(filename_field);
            }
        }
        Ok(Self {
            name: name.into(),
            locations: uris,
            sizes,
            first,
            schema: Schema::new(fields),
            scan_schema: Schema::new(scan_fields),
            include_filename,
            credentials,
        })
    }

    pub fn open_expanded(
        name: impl Into<String>,
        expanded: Vec<glob_hive::ExpandedFile>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let locations: Vec<String> = expanded.into_iter().map(|f| f.uri).collect();
        Self::open_locations(name, locations, credentials, false)
    }

    pub fn keys(&self) -> &[String] {
        &self.locations
    }

    fn read_blocks(
        &self,
        split: &AvroMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let location = &self.locations[split.file_idx];
        let header = &split.file.header;
        let projection = split.projection.as_deref();
        let out_indices: Vec<usize> = match projection {
            Some(proj) => proj.to_vec(),
            None => (0..self.schema.len()).collect(),
        };
        let out_fields: Vec<Field> = out_indices
            .iter()
            .map(|&idx| self.scan_schema.fields[idx].clone())
            .collect();
        let out_schema = Arc::new(Schema::new(out_fields.clone()));
        let filename_idx = if self.scan_schema.len() > self.schema.len() || self.include_filename {
            self.scan_schema
                .fields
                .iter()
                .position(|f| f.name == "filename")
        } else {
            None
        };

        // Map each Avro record field index to its output column index (if projected).
        let mut file_field_to_out = vec![Vec::new(); header.fields.len()];
        let mut projected_from_file = vec![false; out_indices.len()];
        for (out_pos, &schema_idx) in out_indices.iter().enumerate() {
            if Some(schema_idx) == filename_idx
                && !header
                    .fields
                    .iter()
                    .any(|f| f.name.eq_ignore_ascii_case("filename"))
            {
                continue;
            }
            let target_field = &self.scan_schema.fields[schema_idx];
            if let Some(avro_pos) = header
                .fields
                .iter()
                .position(|f| f.name == target_field.name)
            {
                file_field_to_out[avro_pos].push(out_pos);
                projected_from_file[out_pos] = true;
            }
        }

        let zero_width_record = header.fields.iter().all(|f| f.ty.has_zero_byte_encoding());
        let row_bytes = out_fields
            .len()
            .max(1)
            .saturating_mul(size_of::<ScalarValue>());
        let batch_bytes = max_window_bytes.min(SPLIT_BYTES as usize);
        let step = batch_size.min(batch_bytes / row_bytes).clamp(1, 4096);
        let mut buffered_bytes = 0usize;
        let mut columns: Vec<Vec<ScalarValue>> = (0..out_fields.len())
            .map(|_| Vec::with_capacity(step))
            .collect();
        let mut buffered_rows = 0usize;
        let display_filename = crate::redact_uri(location);

        let mut flush = |columns: &mut Vec<Vec<ScalarValue>>,
                         buffered: &mut usize|
         -> exn::Result<bool, IoError> {
            if *buffered == 0 {
                return Ok(true);
            }
            let vecs = out_fields
                .iter()
                .zip(columns.iter())
                .map(|(field, vals)| {
                    Vector::from_scalars(&field.data_type, vals).map_err(IoError::from_vector)
                })
                .collect::<exn::Result<Vec<_>, _>>()?;
            let rv = RowVector::new_with_rows(Arc::clone(&out_schema), vecs, *buffered)
                .map_err(IoError::from_vector)?;
            for col in columns.iter_mut() {
                col.clear();
            }
            *buffered = 0;
            on_batch(rv)
        };

        // Charge the logical range once. A block straddling two read-ahead
        // windows may need to be fetched contiguously for decompression.
        goose_vector::ScanByteBudget::current().charge(split.bytes_hint() as usize)?;
        let mut cur = RangeCursor::new(
            &split.file.reader,
            split.start,
            split.end,
            max_window_bytes.clamp(1, SPLIT_BYTES as usize),
        );
        cur.buf = split.buffered.clone();
        let mut total_zero_width_records = split.prior_rows;
        while cur.remaining() > 0 {
            let (record_count, block_bytes) = cur.block_header()?;
            let framed = cur.read_exact(block_bytes + SYNC_MARKER_LEN)?;
            let (compressed, sync) = framed.split_at(block_bytes);
            if sync != header.sync_marker {
                exn::bail!(IoError::data_corruption("Avro block sync marker mismatch"));
            }
            if record_count == 0 {
                continue;
            }
            let raw_block = decompress_block(&header.codec, compressed)?;
            if zero_width_record {
                if record_count > MAX_ZERO_WIDTH_RECORDS_PER_BLOCK {
                    exn::bail!(IoError::data_corruption(format!(
                        "Avro zero-width block record count {record_count} exceeds limit ({MAX_ZERO_WIDTH_RECORDS_PER_BLOCK})"
                    )));
                }
                total_zero_width_records = total_zero_width_records.saturating_add(record_count);
                if total_zero_width_records > MAX_ZERO_WIDTH_RECORDS_PER_FILE {
                    exn::bail!(IoError::data_corruption(format!(
                        "Avro zero-width file record count exceeds limit ({MAX_ZERO_WIDTH_RECORDS_PER_FILE})"
                    )));
                }
            } else if record_count > raw_block.len() as u64 {
                exn::bail!(IoError::data_corruption(
                    "Avro block record count exceeds decompressed payload bytes"
                ));
            }
            let mut block_cur = ByteCursor::new(&raw_block);
            let mut zero_width_budget = MAX_JSON_ZERO_WIDTH_ITEMS_PER_BLOCK;
            for _ in 0..record_count {
                for (avro_idx, field) in header.fields.iter().enumerate() {
                    if let Some((&out_pos, extra)) = file_field_to_out[avro_idx].split_first() {
                        let val = decode_scalar(
                            &mut block_cur,
                            &field.ty,
                            &out_fields[out_pos].data_type,
                            &mut zero_width_budget,
                        )?;
                        let payload = match &val {
                            ScalarValue::Utf8(s) => s.len(),
                            ScalarValue::Binary(b) => b.len(),
                            ScalarValue::Variant(v) => v.as_bytes().len(),
                            _ => 0,
                        };
                        buffered_bytes += payload * (extra.len() + 1);
                        for &duplicate in extra {
                            columns[duplicate].push(val.clone());
                        }
                        columns[out_pos].push(val);
                    } else {
                        let (dt, _) = field.ty.to_goose_type();
                        let _ =
                            decode_scalar(&mut block_cur, &field.ty, &dt, &mut zero_width_budget)?;
                    }
                }
                for (out_pos, &schema_idx) in out_indices.iter().enumerate() {
                    if projected_from_file[out_pos] {
                        continue;
                    }
                    if Some(schema_idx) == filename_idx {
                        buffered_bytes += display_filename.len();
                        columns[out_pos].push(ScalarValue::Utf8(display_filename.clone()));
                    } else {
                        columns[out_pos]
                            .push(ScalarValue::Null(out_fields[out_pos].data_type.clone()));
                    }
                }
                buffered_rows += 1;
                buffered_bytes += row_bytes;
                if buffered_rows >= step || buffered_bytes >= batch_bytes {
                    if !flush(&mut columns, &mut buffered_rows)? {
                        return Ok(());
                    }
                    buffered_bytes = 0;
                }
            }
            if block_cur.remaining() != 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "Avro block has {} trailing unread bytes",
                    block_cur.remaining()
                )));
            }
        }
        flush(&mut columns, &mut buffered_rows)?;
        Ok(())
    }
}

#[derive(Debug)]
struct AvroMorsel {
    file_idx: usize,
    file: Arc<AvroFile>,
    projection: Option<Arc<[usize]>>,
    start: u64,
    end: u64,
    rows: u64,
    prior_rows: u64,
    buffered: Bytes,
}

impl AvroMorsel {
    fn bytes_hint(&self) -> u64 {
        if self.start == self.file.header.data_offset {
            self.end
        } else {
            self.end - self.start
        }
    }
}

impl CustomMorsel for AvroMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        usize::try_from(self.rows).unwrap_or(usize::MAX)
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        Some(self.bytes_hint())
    }

    fn locality_sub_id(&self) -> u64 {
        (self.file_idx as u64).rotate_left(32) ^ self.start
    }
}

struct FileScan {
    file_idx: usize,
    file: Arc<AvroFile>,
    projection: Option<Arc<[usize]>>,
    next: u64,
    prior_rows: u64,
}

impl FileScan {
    fn claim(
        &mut self,
        cur: &mut RangeCursor<'_>,
        target_rows: u64,
        min_bytes: u64,
        buffered: bool,
    ) -> exn::Result<(AvroMorsel, usize), IoError> {
        let start = self.next;
        let mut rows = 0_u64;
        let mut blocks = 0;
        loop {
            let (count, len) = cur.block_header()?;
            cur.skip(len + SYNC_MARKER_LEN)?;
            blocks += 1;
            rows = rows.saturating_add(count);
            let bytes = cur.pos - start;
            // A pair of framing varints fits in 20 bytes. Hand this window to
            // the driver before peeking into the next one would evict it.
            if cur.remaining() == 0
                || bytes >= SPLIT_BYTES
                || (buffered && bytes + 20 > cur.buf.len() as u64)
                || (rows >= target_rows && bytes >= min_bytes)
            {
                break;
            }
        }
        let split = AvroMorsel {
            file_idx: self.file_idx,
            file: self.file.clone(),
            projection: self.projection.clone(),
            start,
            end: cur.pos,
            rows,
            prior_rows: self.prior_rows,
            buffered: if buffered && cur.base == start {
                std::mem::take(&mut cur.buf)
            } else {
                Bytes::new()
            },
        };
        self.next = cur.pos;
        self.prior_rows = self.prior_rows.saturating_add(rows);
        Ok((split, blocks))
    }
}

// Local drivers claim one window at a time. Only framing is serialized per
// file. Codec work and record decoding run after releasing the claim lock.
struct AvroScan {
    files: Vec<Mutex<FileScan>>,
    window: usize,
    splits: usize,
}

impl goose_vector::MorselCursor for AvroScan {
    fn estimated_splits(&self) -> usize {
        self.splits
    }

    fn next(
        &self,
        driver: usize,
        max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        for n in 0..self.files.len() {
            let mut scan = self.files[(driver + n) % self.files.len()].lock();
            if cancelled() {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Avro scan cancelled"
                ));
            }
            let file = scan.file.clone();
            if scan.next == file.length {
                continue;
            }
            let window = self.window.min((max_window_bytes / 2).max(1));
            let mut cur = RangeCursor::new(&file.reader, scan.next, file.length, window);
            let (split, _) = scan.claim(&mut cur, u64::MAX, u64::MAX, true)?;
            let bytes = split.buffered.len();
            return Ok(Some((IoMorsel::custom(split), bytes)));
        }
        Ok(None)
    }
}

impl AvroTableSource {
    fn scans(
        &self,
        projection: Option<&[usize]>,
    ) -> exn::Result<(Vec<FileScan>, ScanPlanStats), IoError> {
        if projection.is_some_and(|p| p.iter().any(|&idx| idx >= self.scan_schema.len())) {
            exn::bail!(IoError::invalid_sql("Avro projection index out of bounds"));
        }
        let projection = projection.map(Arc::<[usize]>::from);
        let mut scans = Vec::with_capacity(self.locations.len());
        let mut stats = ScanPlanStats {
            total_files: self.locations.len(),
            ..Default::default()
        };
        for (file_idx, location) in self.locations.iter().enumerate() {
            let file = if file_idx == 0 {
                self.first.clone()
            } else {
                Arc::new(AvroFile::open(location, &self.credentials)?)
            };
            stats.bytes_scanned = stats.bytes_scanned.saturating_add(file.length);
            scans.push(FileScan {
                file_idx,
                next: file.header.data_offset,
                file,
                projection: projection.clone(),
                prior_rows: 0,
            });
        }
        Ok((scans, stats))
    }
}

impl TableSource for AvroTableSource {
    fn storage(&self) -> TableStorage<'_> {
        TableStorage::Avro(self.keys())
    }

    fn supports_stable_rescan(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn scan_schema(&self) -> &Schema {
        &self.scan_schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        let total: u64 = self.sizes.iter().sum();
        (total > 0).then_some(total)
    }

    fn estimated_split_count(
        &self,
        _req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<usize, IoError> {
        Ok(self
            .sizes
            .iter()
            .map(|size| size.div_ceil(SPLIT_BYTES).max(1) as usize)
            .sum())
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let (scans, mut stats) = self.scans(req.projection)?;
        let mut morsels = Vec::with_capacity(scans.len());
        for mut scan in scans {
            let file = scan.file.clone();
            let remote = is_remote_uri(&self.locations[scan.file_idx]);
            let probe = if remote { 128 * 1024 } else { 4096 };
            let mut cur = RangeCursor::new(&file.reader, scan.next, file.length, probe);
            while cur.remaining() > 0 {
                let (split, blocks) = scan.claim(
                    &mut cur,
                    req.morsel_size.max(1) as u64,
                    if remote { probe as u64 } else { 0 },
                    false,
                )?;
                stats.total_row_groups += blocks;
                morsels.push(IoMorsel::custom(split));
            }
        }
        Ok((morsels, stats))
    }

    fn plan_local_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(goose_vector::ScanMorsels, ScanPlanStats), IoError> {
        let (scans, stats) = self.scans(req.projection)?;
        let drivers = req.drivers.unwrap_or(1).max(1);
        let window = stats
            .bytes_scanned
            .div_ceil(drivers as u64)
            .clamp(128 * 1024, SPLIT_BYTES);
        let splits = scans
            .iter()
            .map(|s| s.file.length.div_ceil(window) as usize)
            .sum();
        let scan = AvroScan {
            files: scans.into_iter().map(Mutex::new).collect(),
            window: window as usize,
            splits,
        };
        Ok((goose_vector::ScanMorsels::Deferred(Box::new(scan)), stats))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let IoMorsel::Custom(custom) = morsel else {
            exn::bail!(IoError::invalid_sql("AvroTableSource requires AvroMorsel"));
        };
        let Some(avro) = custom.as_any().downcast_ref::<AvroMorsel>() else {
            exn::bail!(IoError::invalid_sql("AvroTableSource requires AvroMorsel"));
        };
        self.read_blocks(avro, batch_size, max_window_bytes, on_batch)
    }
}
