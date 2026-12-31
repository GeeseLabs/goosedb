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

//! Data file format detection and table-function mapping from file extensions.

use goose_io::dataset_layout;
/// Every extension that [`format_name`] recognizes, for shell completion.
pub use goose_io::dataset_layout::DATA_FILE_EXTENSIONS;

use crate::internal_sql::RelationSource;

/// Names the data format implied by the extension of `location`, ignoring the query/fragment
/// of a remote URI and a `.gz` or `.zst` suffix on text formats.
fn extension_format_name(location: &str) -> Option<&'static str> {
    let clean = if goose_io::is_remote_uri(location) {
        location.split(['?', '#']).next().unwrap_or(location)
    } else {
        location
    };
    let name = clean.rsplit(['/', '\\']).next()?;
    let (stem, ext) = name.rsplit_once('.')?;
    if stem.is_empty() {
        return None;
    }
    if ext.eq_ignore_ascii_case("gz") || ext.eq_ignore_ascii_case("zst") {
        let (inner_stem, inner_ext) = stem.rsplit_once('.')?;
        if inner_stem.is_empty() {
            return None;
        }
        let inner = named_format(inner_ext)?;
        return matches!(inner, "csv" | "tsv" | "json" | "jsonl").then_some(inner);
    }
    named_format(ext)
}

/// Names the readable input data format that the extension of `location` stands for, ignoring the
/// query of a remote URI and a `.gz` or `.zst` suffix on text formats. Aliases share one name:
/// `.pq` is `parquet` and `.ndjson` is `jsonl`. Read-side metadata exclusions (such as
/// `*.metadata.json`) return `None`.
pub fn format_name(location: &str) -> Option<&'static str> {
    let ext_fmt = extension_format_name(location)?;
    if ext_fmt == "goose" {
        return Some("goose");
    }
    if !goose_io::is_supported_data_extension(location) {
        return None;
    }
    Some(ext_fmt)
}

/// Names the output file format that the extension of destination `location` stands for, ignoring
/// a remote URI query/fragment and a `.gz` or `.zst` suffix on text formats. Unlike
/// [`format_name`], this does not apply read-side metadata filename exclusions such as
/// `*.metadata.json`.
pub fn output_format_name(location: &str) -> Option<&'static str> {
    extension_format_name(location)
}

/// Resolves the name of a format or one of its aliases.
pub(crate) fn named_format(name: &str) -> Option<&'static str> {
    ["parquet", "avro", "goose", "csv", "tsv", "json", "jsonl"]
        .into_iter()
        .find(|format| dataset_layout::matches_dataset_extension(name, format))
}

/// The table function that reads the file or URI `location`, judged by its extension.
pub(crate) fn reader(location: &str) -> Option<&'static str> {
    Some(match format_name(location)? {
        "parquet" => "read_parquet",
        "avro" => "read_avro",
        "goose" => "read_goose",
        "csv" => "read_csv",
        "tsv" => "read_tsv",
        _ => "read_jsonl",
    })
}

/// Reads a remote URI. The engine itself recognizes a dataset directory from its listing.
pub(crate) fn uri_sql(uri: &str) -> RelationSource {
    RelationSource::file(uri, reader(uri))
}
