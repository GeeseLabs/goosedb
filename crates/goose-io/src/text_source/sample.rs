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

use std::collections::VecDeque;
use std::io::BufRead;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::IoError;
use crate::local_io::AdmittedFile;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::text_source::SampleField;
use crate::text_source::TextFileEntry;
use crate::text_source::TextFormat;
use crate::text_source::TextScanOptions;
use crate::text_source::document;
use crate::text_source::infer_schema_from_sample;
use crate::text_source::open_text_file_in;
use crate::text_source::read_sample_prefix_in;
use crate::text_source::resolve_compression;
use crate::text_source::resolve_file_len;
use crate::text_source::sniff_delimiter;
use crate::text_stream::TextCompression;
use crate::text_stream::read_prefix;

#[derive(PartialEq, Eq)]
struct SampleKey {
    path: String,
    version: (u64, u64),
    format: TextFormat,
    options: TextScanOptions,
    byte_limit: usize,
    record_limit: usize,
}

#[derive(Clone)]
struct Sample {
    fields: Vec<SampleField>,
    compression: TextCompression,
    document: bool,
    delimiter: Option<u8>,
}

// An entry contains only inferred column names/types and dialect flags. Reader handles,
// row data, credentials, and execution state belong to the requesting scan.
#[derive(Default)]
struct Samples(Mutex<VecDeque<(SampleKey, Sample)>>);

impl goose_ir::runtime::Service for Samples {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.text_samples;
}

const CACHE_ENTRIES: usize = 16;
const MAX_ENTRY_BYTES: usize = 32 * 1024;

fn options_fit(path: &str, opts: &TextScanOptions) -> bool {
    path.len()
        .saturating_add(opts.null_strings.iter().flatten().fold(0usize, |n, s| {
            n.saturating_add(size_of::<String>())
                .saturating_add(s.len())
        }))
        .saturating_add(opts.column_types.iter().fold(0usize, |n, (k, _)| {
            n.saturating_add(size_of::<(String, goose_ir::DataType)>())
                .saturating_add(k.len())
        }))
        .saturating_add(
            opts.positional_column_types
                .len()
                .saturating_mul(size_of::<goose_ir::DataType>()),
        )
        <= MAX_ENTRY_BYTES / 2
}

fn fields_fit(fields: &[SampleField]) -> bool {
    fields.iter().fold(0usize, |n, f| {
        n.saturating_add(size_of::<SampleField>())
            .saturating_add(f.name.len())
    }) <= MAX_ENTRY_BYTES / 2
}

pub(crate) fn sample_file(
    (host, io): (&goose_ir::GlobalContext, &Arc<crate::IoGlobalContext>),
    entry: &TextFileEntry,
    store: Option<&Arc<dyn ObjectStore>>,
    format: TextFormat,
    options: &mut TextScanOptions,
    (byte_limit, samples): (usize, usize),
) -> exn::Result<Option<Vec<SampleField>>, IoError> {
    let path = Path::new(&entry.key);
    let local = if is_remote_uri(&entry.key) {
        None
    } else {
        let mut file =
            AdmittedFile::open_in(io, path).map_err(|e| crate::local_access_error(path, e))?;
        file.set_tenant(&options.tenant);
        Some(file)
    };
    let record_limit = options.sample_size.div_ceil(samples).max(1);
    // Unix versions include device, inode, size, nanosecond mtime and ctime.
    // A fresh open on every use still enforces access and detects atomic path replacement.
    let cache_key = local
        .as_ref()
        .filter(|_| {
            cfg!(unix)
                && host.cgroup_memory_limit_bytes().is_none()
                && options_fit(&entry.key, options)
        })
        .and_then(AdmittedFile::regular_file_version)
        .map(|version| SampleKey {
            path: entry.key.clone(),
            version,
            format,
            options: options.clone(),
            byte_limit,
            record_limit,
        });
    let cache = cache_key
        .as_ref()
        .map(|_| host.service_or_init(|_| Samples::default()));
    if let (Some(cache), Some(key)) = (&cache, &cache_key) {
        let entries = cache.0.lock();
        if let Some((_, sample)) = entries.iter().rev().find(|(k, _)| k == key) {
            let _ = entry.file_len.set(key.version.0);
            let _ = entry.compression.set(sample.compression);
            let _ = entry.json_document.set(sample.document);
            options.delimiter = sample.delimiter;
            return Ok(Some(sample.fields.clone()));
        }
    }
    let (sample, truncated, compression) = if let Some(file) = local {
        let len = file
            .metadata()
            .map_err(|e| crate::local_access_error(path, e))?
            .len();
        let _ = entry.file_len.set(len);
        let mut file = BufReader::new(file);
        let (_, mut compression) = TextCompression::location(&entry.key);
        if compression == TextCompression::None {
            compression = TextCompression::detect(
                file.fill_buf()
                    .map_err(|e| crate::local_access_error(path, e))?,
            );
        }
        let _ = entry.compression.set(compression);
        let (sample, truncated) = read_prefix(compression.decode(file)?, byte_limit)?;
        (sample, truncated, compression)
    } else {
        let len = resolve_file_len(entry, store)?;
        let compression = resolve_compression(io, entry, store)?;
        let (sample, truncated) = if compression == TextCompression::None {
            read_sample_prefix_in(io, &entry.key, store, len, byte_limit)?
        } else {
            read_prefix(
                compression.decode(open_text_file_in(io, &entry.key, store, len)?)?,
                byte_limit,
            )?
        };
        (sample, truncated, compression)
    };
    if sample.is_empty() {
        return Ok(None);
    }
    if format == TextFormat::Csv && options.delimiter.is_none() {
        options.delimiter = Some(sniff_delimiter(&sample, options, truncated));
    }
    let document = *entry
        .json_document
        .get_or_init(|| document::detect(&sample));
    let fields = infer_schema_from_sample(
        format,
        &sample,
        options,
        record_limit,
        truncated,
        document,
        &entry.key,
    )?;
    if let (Some(cache), Some(key)) = (cache, cache_key)
        && fields_fit(&fields)
        && crate::object_store::local::file_version(path).ok() == Some(key.version)
    {
        let mut entries = cache.0.lock();
        entries.retain(|(k, _)| k != &key);
        if entries.len() >= CACHE_ENTRIES {
            entries.pop_front();
        }
        entries.push_back((
            key,
            Sample {
                fields: fields.clone(),
                compression,
                document,
                delimiter: options.delimiter,
            },
        ));
    }
    Ok(Some(fields))
}
