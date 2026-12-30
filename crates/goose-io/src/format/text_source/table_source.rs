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

//! Stripe planning, distributed stage codec, and [`TableSource`] execution for [`TextTableSource`].

use std::any::Any;
use std::collections::HashMap;
use std::io::Cursor;
use std::io::Read;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::source::TableStorage;

use crate::IoError;
use crate::glob_hive::expand_locations_with_roots;
use crate::opendal_store::is_remote_uri;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;
use crate::text_source::CSV_SCAN_CHUNK_BYTES;
use crate::text_source::CsvColumns;
use crate::text_source::CsvStripes;
use crate::text_source::PhysicalHiveValues;
use crate::text_source::TextFileEntry;
use crate::text_source::TextFormat;
use crate::text_source::TextMorsel;
use crate::text_source::TextMorselPayload;
use crate::text_source::TextTableSource;
use crate::text_source::csv::CsvCursor;
use crate::text_source::csv::CsvRecord;
use crate::text_source::csv::compute_quote_safe_csv_stripes_streaming;
use crate::text_source::csv::csv_columns;
use crate::text_source::csv::map_csv_headers;
use crate::text_source::deferred_scan;
use crate::text_source::document;
use crate::text_source::jsonl::read_jsonl_aligned_stripe;
use crate::text_source::layout::resolve_compression;
use crate::text_source::layout::resolve_file_len;
use crate::text_source::options::open_text_file_in;
use crate::text_source::options::read_byte_range_in;
use crate::text_source::options::read_sample_prefix_in;
use crate::text_source::options::wrap_csv_error;
use crate::text_source::output::TextOutput;
use crate::text_stream::MAX_TEXT_RECORD_BYTES;
use crate::text_stream::TextCompression;
use crate::text_stream::TextRecords;
use crate::text_stream::read_prefix;

pub(crate) fn jsonl_records(raw: &[u8]) -> impl Iterator<Item = &[u8]> {
    document::sequence(raw.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(raw), false)
}

impl TextTableSource {
    fn resolve_csv_stripes(
        &self,
        entry: &TextFileEntry,
        target: u64,
    ) -> exn::Result<CsvStripes, IoError> {
        let mut cached = entry.csv_stripes.lock();
        if let Some(layout) = cached.as_ref().filter(|l| l.target == target) {
            return Ok(layout.clone());
        }
        let scan = compute_quote_safe_csv_stripes_streaming(
            &entry.key,
            self.store.as_ref(),
            target,
            CSV_SCAN_CHUNK_BYTES,
            self.options.delimiter_for(self.format),
            &self.options,
            self.options
                .skip_leading_records
                .saturating_add(usize::from(self.options.has_header())),
        )?;
        let _ = entry.file_len.set(scan.total_len);
        let layout = CsvStripes {
            target,
            ranges: scan.ranges,
            start_lines: Some(scan.start_lines),
        };
        *cached = Some(layout.clone());
        Ok(layout)
    }

    fn csv_positions(
        &self,
        file_idx: usize,
        entry: &TextFileEntry,
        stripes: &[(u64, u64)],
    ) -> exn::Result<CsvColumns, IoError> {
        if let Some(positions) = entry.csv_positions.get() {
            return Ok(positions.clone());
        }
        let delimiter = self.options.delimiter_for(self.format);
        if !self.options.has_header() {
            let mut row = Vec::new();
            for &(start, end) in stripes {
                let raw = read_byte_range_in(
                    &self.io,
                    &entry.key,
                    self.store.as_ref(),
                    start,
                    (end - start) as usize,
                )?;
                let mut cursor = CsvCursor::new(&raw, delimiter, &self.options);
                if cursor
                    .next_valid(&mut row, self.options.ignore_errors)
                    .map_err(|e| wrap_csv_error(&entry.key, Some(cursor.record_line), e))?
                {
                    break;
                }
            }
            let empty_hive = HashMap::new();
            let physical_hive = self
                .physical_hive_values
                .get(file_idx)
                .map_or(&empty_hive, Arc::as_ref);
            let cols = CsvColumns::positional_with_hive(
                self.physical_schema.len(),
                row.len(),
                physical_hive,
            )?;
            return Ok(entry.csv_positions.get_or_init(|| cols).clone());
        }
        let header_len = stripes
            .first()
            .map_or(resolve_file_len(entry, self.store.as_ref())?, |s| s.0);
        let raw = read_byte_range_in(
            &self.io,
            &entry.key,
            self.store.as_ref(),
            0,
            header_len as usize,
        )?;
        let mut cursor = CsvCursor::new(&raw, delimiter, &self.options);
        cursor
            .skip_records(
                self.options.skip_leading_records,
                self.options.ignore_errors,
            )
            .map_err(|e| wrap_csv_error(&entry.key, Some(cursor.record_line), e))?;
        let names = csv_columns(&mut cursor, &self.options)
            .map_err(|e| wrap_csv_error(&entry.key, Some(cursor.record_line), e))?;
        let positions = map_csv_headers(&names, &self.physical_schema);
        Ok(entry
            .csv_positions
            .get_or_init(|| CsvColumns {
                positions,
                count: names.len(),
            })
            .clone())
    }

    fn build_morsel(
        &self,
        file: (&TextFileEntry, u64),
        span: (u64, u64, u64, bool),
        compression: TextCompression,
        columns: Option<&CsvColumns>,
        projection: Option<Vec<usize>>,
        (hive_values, physical_hive_values): (Vec<ScalarValue>, PhysicalHiveValues),
    ) -> TextMorsel {
        let (entry, file_len) = file;
        let (stripe_idx, byte_start, byte_end, aligned_boundaries) = span;
        let payload = if self.format == TextFormat::Jsonl {
            TextMorselPayload::Jsonl {
                document: entry.json_document.get().copied().unwrap_or(false),
                leaves: Vec::new(),
                variant_fields: Vec::new(),
            }
        } else {
            TextMorselPayload::Csv {
                prefix: None,
                start_line: Some(1),
                file_col_count: columns.map_or(0, |c| c.count),
                positions: columns.map_or_else(|| Arc::from([]), |c| c.positions.clone()),
            }
        };
        TextMorsel {
            file_key: entry.key.clone(),
            stripe_idx,
            byte_start,
            byte_end,
            format: self.format,
            compression,
            buffered_text: None,
            payload,
            options: self.options.clone(),
            physical_schema: self.physical_schema.clone(),
            full_schema: self.schema.clone(),
            projection,
            hive_values,
            physical_hive_values,
            aligned_boundaries,
            file_len,
        }
    }

    fn driver_stripe_bytes(&self, morsel_size: usize) -> u64 {
        let bytes = morsel_size
            .max(1)
            .saturating_mul(self.physical_schema.nominal_row_bytes());
        self.stripe_bytes.min(bytes as u64).max(1)
    }

    pub(crate) fn can_prune_file(&self, file_idx: usize, filters: &[Expr]) -> bool {
        if self.options.ignore_errors {
            return self.hive.can_prune_file_with(
                file_idx,
                &self.schema,
                self.physical_schema.len(),
                filters,
                None,
            );
        }
        let filtered;
        let physical_hive = match self.physical_hive_values.get(file_idx) {
            Some(values)
                if values.keys().any(|&idx| {
                    self.physical_schema
                        .fields()
                        .get(idx)
                        .is_some_and(|f| f.data_type == goose_ir::DataType::Variant)
                }) =>
            {
                filtered = values
                    .iter()
                    .filter(|&(&idx, _)| {
                        self.physical_schema
                            .fields()
                            .get(idx)
                            .is_some_and(|f| f.data_type != goose_ir::DataType::Variant)
                    })
                    .map(|(&idx, value)| (idx, value.clone()))
                    .collect::<HashMap<_, _>>();
                Some(&filtered)
            }
            Some(values) => Some(values.as_ref()),
            None => None,
        };
        self.hive.can_prune_file_with(
            file_idx,
            &self.schema,
            self.physical_schema.len(),
            filters,
            physical_hive,
        )
    }

    fn plan_stripes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        stripe_bytes: u64,
        drivers: Option<usize>,
        defer_csv: bool,
    ) -> exn::Result<(Vec<TextMorsel>, ScanPlanStats, u64), IoError> {
        let mut stats = ScanPlanStats {
            total_files: self.files.len() + self.pre_pruned_files,
            pruned_files: self.pre_pruned_files,
            ..Default::default()
        };
        let mut morsels = Vec::new();
        let implicit;
        let projection = match projection {
            None if self.visible_schema.is_some() => {
                implicit = (0..self.schema().len()).collect::<Vec<_>>();
                Some(implicit.as_slice())
            }
            other => other,
        };
        let proj_opt = projection.map(|p| p.to_vec());

        let mut files = Vec::new();
        let mut splittable_bytes = 0u64;
        for (file_idx, entry) in self.files.iter().enumerate() {
            if self.can_prune_file(file_idx, filters) {
                stats.pruned_files += 1;
                continue;
            }
            let compression = resolve_compression(&self.io, entry, self.store.as_ref())?;
            if self.format == TextFormat::Jsonl && entry.json_document.get().is_none() {
                // Schema sampling may skip this file. Check its framing only after Hive pruning.
                let len = resolve_file_len(entry, self.store.as_ref())?;
                let max_bytes = 8192;
                let (sample, _) = if compression == TextCompression::None {
                    read_sample_prefix_in(
                        &self.io,
                        &entry.key,
                        self.store.as_ref(),
                        len,
                        max_bytes,
                    )?
                } else {
                    read_prefix(
                        compression.decode(open_text_file_in(
                            &self.io,
                            &entry.key,
                            self.store.as_ref(),
                            len,
                        )?)?,
                        max_bytes,
                    )?
                };
                let _ = entry.json_document.set(document::detect(&sample));
            }
            if drivers.is_some() && self.stdin.is_none() && compression == TextCompression::None {
                splittable_bytes =
                    splittable_bytes.saturating_add(resolve_file_len(entry, self.store.as_ref())?);
            }
            files.push((file_idx, entry, compression));
        }
        let stripe_bytes = drivers.map_or(stripe_bytes, |d| {
            (splittable_bytes / (d.max(1) as u64).saturating_mul(4))
                .clamp(stripe_bytes.min(256 * 1024), stripe_bytes)
        });
        for (file_idx, entry, compression) in files {
            let hive_values = (
                self.hive
                    .per_file_values
                    .get(file_idx)
                    .cloned()
                    .unwrap_or_default(),
                self.physical_hive_values
                    .get(file_idx)
                    .cloned()
                    .unwrap_or_default(),
            );

            if compression != TextCompression::None
                || self.stdin.is_some()
                || defer_csv
                || entry.json_document.get() == Some(&true)
            {
                let file_len = resolve_file_len(entry, self.store.as_ref())?;
                if file_len != 0 {
                    stats.total_row_groups += 1;
                    stats.bytes_scanned += file_len;
                    morsels.push(self.build_morsel(
                        (entry, file_len),
                        (0, 0, file_len, true),
                        compression,
                        None,
                        proj_opt.clone(),
                        hive_values,
                    ));
                }
                continue;
            }
            match self.format {
                TextFormat::Csv | TextFormat::Tsv => {
                    let layout = self.resolve_csv_stripes(entry, stripe_bytes)?;
                    let mut stripes = layout.ranges;
                    let mut start_lines = layout.start_lines;
                    let file_len = resolve_file_len(entry, self.store.as_ref())?;
                    // Stripe zero owns the skipped prefix even when there are no
                    // data records. Keep that debit on the worker doing the scan.
                    if file_len != 0 && stripes.is_empty() {
                        stripes.push((file_len, file_len));
                        if let Some(lines) = &mut start_lines {
                            lines.push(1);
                        }
                    }
                    stats.total_row_groups += stripes.len();
                    stats.bytes_scanned += file_len;
                    if file_len == 0 {
                        continue;
                    }
                    let columns = self.csv_positions(file_idx, entry, &stripes)?;
                    for (stripe_idx, (start, end)) in stripes.into_iter().enumerate() {
                        let mut morsel = self.build_morsel(
                            (entry, file_len),
                            (stripe_idx as u64, start, end, true),
                            compression,
                            Some(&columns),
                            proj_opt.clone(),
                            hive_values.clone(),
                        );
                        if let TextMorselPayload::Csv { start_line, .. } = &mut morsel.payload {
                            *start_line = start_lines
                                .as_ref()
                                .and_then(|lines| lines.get(stripe_idx).copied())
                                .or_else(|| (start == 0).then_some(1));
                        }
                        morsels.push(morsel);
                    }
                }
                TextFormat::Jsonl => {
                    let file_len = resolve_file_len(entry, self.store.as_ref())?;
                    if file_len == 0 {
                        continue;
                    }
                    stats.bytes_scanned += file_len;
                    let mut start = 0u64;
                    let mut stripe_idx = 0u64;
                    let mut skip = self.options.skip_leading_records;
                    while start < file_len {
                        let mut end = start.saturating_add(stripe_bytes).min(file_len);
                        // A skipped prefix may span several independently scheduled stripes.
                        // Count only complete records and leave the final stripe lazy.
                        if skip > 0 && end < file_len {
                            end = end.min(start.saturating_add(64 * 1024));
                            let raw = read_jsonl_aligned_stripe(
                                &entry.key,
                                self.store.as_ref(),
                                start,
                                end,
                                file_len,
                                false,
                            )?;
                            let count = jsonl_records(&raw)
                                .filter(|r| !r.trim_ascii().is_empty())
                                .take(skip)
                                .count();
                            if count < skip {
                                skip -= count;
                                start = end;
                                continue;
                            }
                        }
                        stats.total_row_groups += 1;
                        let mut morsel = self.build_morsel(
                            (entry, file_len),
                            (stripe_idx, start, end, start == 0 && end == file_len),
                            compression,
                            None,
                            proj_opt.clone(),
                            hive_values.clone(),
                        );
                        if stripe_idx == 0 && skip != self.options.skip_leading_records {
                            Arc::make_mut(&mut morsel.options).skip_leading_records = skip;
                        }
                        morsels.push(morsel);
                        skip = 0;
                        start = end;
                        stripe_idx += 1;
                    }
                }
            }
        }

        Ok((morsels, stats, stripe_bytes))
    }
}

impl TableSource for TextTableSource {
    /// Rebuild file-dependent state together. The schema and parser settings
    /// belong to the registration, stripe boundaries and lengths to this scan.
    fn refresh_snapshot(
        &self,
        roots: Option<&[String]>,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, IoError> {
        if self.stdin.is_some() {
            return Ok(None);
        }
        if let Some(roots) = roots.or(self.dataset_roots.as_deref()) {
            let expanded = expand_locations_with_roots(
                roots,
                &self.storage_credentials,
                Some(|path: &str| TextFormat::from_location(path) == Some(self.format)),
            )?;
            if expanded.iter().map(|f| &f.uri).ne(&self.keys) {
                let mut fresh = Self::open_locations_with_schema(
                    &self.name,
                    roots.to_vec(),
                    Some(self.format),
                    (*self.options).clone(),
                    self.physical_schema.clone(),
                    self.storage_credentials.clone(),
                )?;
                fresh.stripe_bytes = self.stripe_bytes;
                fresh.dataset_roots = Some(roots.into());
                if self.visible_schema.is_none() {
                    fresh.visible_schema = None;
                }
                if !self.partition_columns.columns.is_empty() {
                    fresh = fresh.with_declared_partition_columns(&self.partition_columns.columns);
                }
                return Ok(Some(Arc::new(fresh)));
            }
        }
        // Keep multi-file scans lazy so Hive pruning can exclude files before I/O.
        let revision = if self.keys.len() == 1 && self.dataset_roots.is_none() {
            crate::object_store::file_stamps(&self.keys, self.store.as_ref())?
        } else {
            None
        };
        if revision.is_some() && revision == self.revision {
            return Ok(None);
        }
        let mut fresh = self.clone_with_declared_partition_columns(&self.partition_columns.columns);
        for (index, file) in fresh.files.iter_mut().enumerate() {
            *file = TextFileEntry::new(&file.key, self.format);
            if let Some(stamps) = &revision {
                file.file_len = OnceLock::from(stamps[index].1);
            }
        }
        fresh.revision = revision;
        Ok(Some(Arc::new(fresh)))
    }

    fn snapshot_files(&self) -> Option<&[(String, u64, u64)]> {
        self.revision.as_deref()
    }

    fn storage(&self) -> TableStorage<'_> {
        match self.format() {
            TextFormat::Csv => TableStorage::Csv(self.keys()),
            TextFormat::Tsv => TableStorage::Tsv(self.keys()),
            TextFormat::Jsonl => TableStorage::Jsonl(self.keys()),
        }
    }

    fn partition_columns(&self) -> Vec<String> {
        self.partition_columns()
    }

    fn with_declared_partition_columns(&self, declared: &[String]) -> Option<Arc<dyn TableSource>> {
        Some(Arc::new(
            self.clone_with_declared_partition_columns(declared),
        ))
    }

    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn supports_distributed_scan(&self) -> bool {
        self.stdin.is_none()
    }

    fn storage_credentials_wire(&self) -> Vec<goose_vector::WireGrantEntry> {
        self.storage_credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        self.encode_stage_scan(filters)
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        self.visible_schema.as_ref().unwrap_or(&self.schema)
    }

    fn scan_schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        if let Some(bytes) = &self.stdin {
            return Some(bytes.len() as u64);
        }
        if self.store.is_some() {
            // Avoid eager HEAD calls across all remote files (preserves 0-GET pruning).
            return self.files.first().and_then(|f| f.file_len.get().copied());
        }
        let total: u64 = self
            .files
            .iter()
            .filter_map(|f| std::fs::metadata(&f.key).ok().map(|m| m.len()))
            .sum();
        Some(total)
    }

    fn estimated_scan_input_bytes(
        &self,
        _projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        // Text readers consume every byte of a surviving file even for an empty projection.
        self.files
            .iter()
            .enumerate()
            .filter(|(i, _)| !self.can_prune_file(*i, filters))
            .try_fold(0u64, |total, (_, file)| {
                Some(total.saturating_add(*file.file_len.get()?))
            })
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let cap = match req.drivers {
            Some(_) => self.driver_stripe_bytes(req.morsel_size),
            None => self.stripe_bytes,
        };
        let (morsels, stats, _) =
            self.plan_stripes(req.projection, req.filters, cap, req.drivers, false)?;
        Ok((morsels.into_iter().map(IoMorsel::custom).collect(), stats))
    }

    fn estimated_split_count(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<usize, IoError> {
        if (self.format == TextFormat::Jsonl && !self.has_compressed_input())
            || self.stdin.is_some()
        {
            return self.plan_morsels(req).map(|(splits, _)| splits.len());
        }
        let (files, _, stripe_bytes) =
            self.plan_stripes(req.projection, req.filters, self.stripe_bytes, None, true)?;
        Ok(deferred_scan::estimated_splits(&files, stripe_bytes))
    }

    fn plan_local_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(goose_vector::ScanMorsels, ScanPlanStats), IoError> {
        if (self.format == TextFormat::Jsonl && !self.has_compressed_input())
            || self.stdin.is_some()
        {
            let (splits, stats) = self.plan_morsels(req)?;
            return Ok((goose_vector::ScanMorsels::Fixed(splits), stats));
        }
        let drivers = req.drivers.unwrap_or(1);
        let cap = self.driver_stripe_bytes(req.morsel_size);
        let (files, stats, stripe_bytes) =
            self.plan_stripes(req.projection, req.filters, cap, Some(drivers), true)?;
        if drivers > 1
            && (self.store.is_none()
                || files
                    .iter()
                    .any(|f| f.file_len > CSV_SCAN_CHUNK_BYTES as u64))
            && files.iter().all(|file| {
                file.format != TextFormat::Jsonl && file.compression == TextCompression::None
            })
        {
            let cursor =
                deferred_scan::PositionalScan::new(files, stripe_bytes, self.store.clone());
            return Ok((goose_vector::ScanMorsels::Deferred(Box::new(cursor)), stats));
        }
        let scan = deferred_scan::CsvScan::new(files, self.store.clone(), stripe_bytes, drivers);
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
        let Some(tm) = morsel.downcast_custom::<TextMorsel>() else {
            exn::bail!(IoError::data_corruption(
                "TextTableSource received non-Text morsel"
            ));
        };
        let sequential = tm.buffered_text.is_none()
            && (tm.compression != TextCompression::None
                || self.stdin.is_some()
                || tm.is_json_document());
        let max_record = (max_window_bytes / 4).clamp(1, MAX_TEXT_RECORD_BYTES);
        let mut output = TextOutput::new(
            tm,
            batch_size,
            if sequential {
                max_record
            } else {
                max_window_bytes
            },
            on_batch,
        )?;
        let delim = tm.options.delimiter_for(tm.format);
        let opts = &tm.options;

        if sequential {
            let input: Box<dyn Read + Send> = if let Some(bytes) = &self.stdin {
                Box::new(Cursor::new(bytes.clone()))
            } else {
                open_text_file_in(&self.io, &tm.file_key, self.store.as_ref(), tm.file_len)?
            };
            // Remote reads charge ranges and compressed streams charge decoded
            // bytes. Local files and stdin replay charge the executing scan here.
            let input = if tm.compression == TextCompression::None
                && (self.stdin.is_some() || !is_remote_uri(&tm.file_key))
            {
                crate::text_stream::metered_reader(input)
            } else {
                input
            };
            let csv = (tm.format != TextFormat::Jsonl).then_some((
                delim,
                opts.quote,
                opts.escape.unwrap_or(opts.quote),
            ));
            let mut records =
                TextRecords::new(tm.compression.decode_with_window(input, max_record)?, csv)?;
            let mut record = Vec::new();
            if csv.is_none() {
                let mut objects =
                    document::DocumentRecords::new(records.into_inner(), tm.is_json_document());
                let mut skip = tm.options.skip_leading_records;
                while objects.next(&mut record, max_record, false)? {
                    if skip > 0 {
                        skip -= 1;
                        continue;
                    }
                    if !output.json_lines(std::iter::once((
                        record.len(),
                        std::str::from_utf8(&record),
                    )))? {
                        return Ok(());
                    }
                }
                output.flush()?;
                return Ok(());
            }
            let mut columns = None;
            let mut fields = CsvRecord::default();
            for _ in 0..tm.options.skip_leading_records {
                if !records.next(&mut record, max_record)? {
                    return Ok(());
                }
                output.advance_csv_lines(&record);
            }
            while records.next(&mut record, max_record)? {
                if !output.csv_records(&record, &mut fields, &mut columns)? {
                    return Ok(());
                }
            }
        } else if tm.format == TextFormat::Jsonl {
            let loaded;
            let raw = if let Some(buffer) = &tm.buffered_text {
                buffer.as_ref()
            } else {
                loaded = read_jsonl_aligned_stripe(
                    &tm.file_key,
                    self.store.as_ref(),
                    tm.byte_start,
                    tm.byte_end,
                    tm.file_len,
                    tm.aligned_boundaries,
                )?;
                &loaded
            };
            if !output.json_records(raw)? {
                return Ok(());
            }
        } else {
            let loaded;
            let raw = if let Some(bytes) = &tm.buffered_text {
                bytes.as_ref()
            } else {
                // Deferred stripes are charged while filling buffered_text. Fixed
                // stripes own disjoint ranges, including the header on stripe zero.
                let start = if tm.stripe_idx == 0 { 0 } else { tm.byte_start };
                let bytes = usize::try_from(tm.byte_end.saturating_sub(start))
                    .map_err(|_| IoError::overflow("CSV stripe exceeds address space"))?;
                goose_vector::ScanByteBudget::current().charge(bytes)?;
                if tm.byte_start == tm.byte_end {
                    return Ok(());
                }
                loaded = read_byte_range_in(
                    &self.io,
                    &tm.file_key,
                    self.store.as_ref(),
                    tm.byte_start,
                    tm.byte_end.saturating_sub(tm.byte_start) as usize,
                )?;
                &loaded
            };
            let TextMorselPayload::Csv {
                prefix,
                file_col_count,
                positions,
                ..
            } = &tm.payload
            else {
                exn::bail!(IoError::data_corruption(
                    "CSV scan received non-CSV morsel payload"
                ));
            };
            let mut columns = Some(CsvColumns {
                positions: positions.clone(),
                count: *file_col_count,
            });
            let mut fields = CsvRecord::default();
            if let Some(prefix) = prefix
                && !output.csv_records(prefix, &mut fields, &mut columns)?
            {
                return Ok(());
            }
            if !output.csv_records(raw, &mut fields, &mut columns)? {
                return Ok(());
            }
        }
        output.flush()?;
        Ok(())
    }
}
