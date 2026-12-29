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

//! Data file formats and dataset directories as the zero-SQL commands see them.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_io::dataset_layout;
use goose_io::iceberg::metadata::find_latest_metadata_file_with_version;
use goose_io::iceberg::metadata::is_iceberg_table_dir;
use goose_ir::ErrorCode;

use crate::error::CliError;

/// Every extension that [`format_name`] recognizes, for shell completion.
pub const DATA_FILE_EXTENSIONS: &[&str] = &[
    "parquet", "parq", "pq", "avro", "csv", "tsv", "json", "jsonl", "ndjson", "goose",
];

const ICEBERG_READER: &str = "read_iceberg";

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

/// Whether `raw` contains glob metacharacters (`*`, `?`, `[`), ignoring HTTP(S) query strings
/// and Windows verbatim (`\\?\`) path prefixes via [`goose_io::contains_glob`].
pub(crate) fn has_glob_chars(raw: &str) -> bool {
    let stripped = if goose_io::is_remote_uri(raw) || goose_io::is_sample_uri(raw) {
        raw.split(['?', '#']).next().unwrap_or(raw)
    } else {
        raw
    };
    goose_io::contains_glob(raw) || stripped.contains('[')
}

/// Whether `raw` is explicitly written as a local filesystem path (contains a separator or starts
/// with `.` or `~`, excluding remote/sample URIs) rather than a bare identifier that could also
/// name a table.
pub(crate) fn is_explicit_local_path(raw: &str) -> bool {
    !(goose_io::is_remote_uri(raw) || goose_io::is_sample_uri(raw))
        && (raw.contains(['/', '\\']) || raw.starts_with('.') || raw.starts_with('~'))
}

/// Resolves a `file://` URI into its local filesystem path string, leaving all other inputs
/// unchanged so local dataset, overlap, overwrite, and Iceberg checks see one canonical path.
pub(crate) fn normalize_file_uri(raw: &str) -> exn::Result<String, CliError> {
    if raw
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("file://"))
    {
        let path = goose_io::local_path_from_location(raw).map_err(CliError::from_io)?;
        return Ok(path.to_string_lossy().into_owned());
    }
    Ok(raw.to_owned())
}

/// Verifies that `path`, if it exists, refers to a regular file rather than a FIFO, socket,
/// device, or directory. Missing paths are allowed so dry-run (`--show-sql`) callers can format
/// SQL for nonexistent files.
pub(crate) fn ensure_regular_file(path: &Path) -> exn::Result<(), CliError> {
    match fs::metadata(path) {
        Ok(meta) if meta.is_file() => Ok(()),
        Ok(_) => {
            Err(CliError::invalid_arg(format!("'{}' is not a regular file", path.display())).into())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => {
            Err(CliError::invalid_arg(format!("Cannot inspect '{}': {e}", path.display())).into())
        }
    }
}

/// Checks whether `dir` is a local Apache Iceberg table directory. Rejects a symlinked
/// `metadata` entry or non-regular `version-hint.text` so an Iceberg table cannot silently fall
/// back to raw data-file scanning or block on a FIFO.
pub(crate) fn check_iceberg_dir(dir: &Path) -> exn::Result<bool, CliError> {
    let meta_dir = dir.join("metadata");
    match fs::symlink_metadata(&meta_dir) {
        Ok(meta) if meta.file_type().is_symlink() => exn::bail!(CliError::invalid_arg(format!(
            "Directory '{}' has a symlinked 'metadata' entry; refusing to scan raw data files",
            dir.display()
        ))),
        Ok(meta) if meta.file_type().is_dir() => {
            let hint = meta_dir.join("version-hint.text");
            match fs::symlink_metadata(&hint) {
                Ok(hint_meta) if !hint_meta.file_type().is_file() => {
                    exn::bail!(CliError::invalid_arg(format!(
                        "Iceberg metadata hint '{}' is not a regular file",
                        hint.display()
                    )));
                }
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    exn::bail!(CliError::invalid_arg(format!(
                        "Cannot inspect '{}': {e}",
                        hint.display()
                    )));
                }
                _ => {}
            }
            Ok(is_iceberg_table_dir(dir))
        }
        _ => Ok(false),
    }
}

/// Whether `dir` or any non-skipped subdirectory below it is a local Iceberg table directory.
pub(crate) fn contains_iceberg_dir(dir: &Path) -> exn::Result<bool, CliError> {
    if check_iceberg_dir(dir)? {
        return Ok(true);
    }
    let listing = list(dir)?;
    for sub in &listing.dirs {
        if contains_iceberg_dir(sub)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the given table function synthesizes Hive virtual partition columns from `k=v`
/// subdirectory names.
pub(crate) fn supports_hive_partitions(reader: &str) -> bool {
    matches!(
        reader,
        "read_parquet" | "read_csv" | "read_tsv" | "read_jsonl"
    )
}

/// Whether `dir` contains any Hive `key=value` partition directory below it.
pub(crate) fn has_hive_partition_dirs(dir: &Path) -> exn::Result<bool, CliError> {
    let listing = list(dir)?;
    for sub in &listing.dirs {
        if is_partition_dir(sub) {
            return Ok(true);
        }
        if !check_iceberg_dir(sub)? && has_hive_partition_dirs(sub)? {
            return Ok(true);
        }
    }
    Ok(false)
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
pub(crate) fn uri_sql(uri: &str) -> String {
    let quoted = uri.replace('\'', "''");
    match reader(uri) {
        Some(function) => format!("{function}('{quoted}')"),
        None => format!("'{quoted}'"),
    }
}

/// A local file or directory that one table function reads as one relation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dataset {
    pub path: PathBuf,
    pub reader: &'static str,
}

impl Dataset {
    /// The dataset that the file `path` holds.
    pub(crate) fn file(path: &Path) -> exn::Result<Self, CliError> {
        ensure_regular_file(path)?;
        let reader = reader(&path.to_string_lossy())
            .ok_or_else(|| CliError::invalid_arg("Unsupported data file format"))?;
        Ok(Self {
            path: path.to_owned(),
            reader,
        })
    }

    /// The only dataset in the directory `root`: an Iceberg table, or data files of one format
    /// at any depth (skipping excluded tool directories during format inference while still
    /// rejecting matching physical files inside tool directories).
    pub(crate) fn directory(root: &Path) -> exn::Result<Self, CliError> {
        let readers = readers_below_filtered(root, true)?;
        let mut names = readers.iter().copied();
        match (names.next(), names.next()) {
            (Some(reader), None) if reader != ICEBERG_READER || check_iceberg_dir(root)? => {
                if reader != ICEBERG_READER {
                    if has_tool_dir_conflict(root, reader)? {
                        exn::bail!(CliError::invalid_arg(format!(
                            "Directory '{}' contains matching data files inside an excluded tool directory; specify individual files or clean the tool directory",
                            root.display()
                        )));
                    }
                    if !supports_hive_partitions(reader) && has_hive_partition_dirs(root)? {
                        exn::bail!(CliError::invalid_arg(format!(
                            "Directory '{}' is Hive-partitioned, which is not supported for {reader}; inspect or copy individual partition files instead",
                            root.display()
                        )));
                    }
                }
                Ok(Self {
                    path: root.to_owned(),
                    reader,
                })
            }
            (None, _) => Err(CliError::invalid_arg(format!(
                "Directory '{}' holds no data files",
                root.display()
            ))
            .into()),
            _ => Err(CliError::invalid_arg(format!(
                "Directory '{}' holds several datasets; name one of them",
                root.display()
            ))
            .into()),
        }
    }

    /// Validates and formats the path string for a table function call, rejecting non-UTF-8
    /// paths and glob metacharacters and appending a trailing slash when a directory name ends
    /// with a recognized data-file extension so table functions and `DESCRIBE` treat it as a
    /// directory instead of a single file.
    pub(crate) fn sql_path(&self) -> exn::Result<String, CliError> {
        let path = self
            .path
            .to_str()
            .ok_or_else(|| CliError::invalid_arg("Expected a UTF-8 path"))?;
        if has_glob_chars(path) {
            exn::bail!(CliError::invalid_arg(
                "Expected a data path without glob characters"
            ));
        }
        let mut out = path.to_owned();
        if self.path.is_dir()
            && (format_name(&out).is_some() || output_format_name(&out).is_some())
            && !out.ends_with(['/', '\\'])
        {
            out.push('/');
        }
        Ok(out)
    }

    /// The table function call that reads this dataset.
    pub(crate) fn sql(&self) -> exn::Result<String, CliError> {
        let path = self.sql_path()?;
        Ok(format!("{}('{}')", self.reader, path.replace('\'', "''")))
    }

    /// Whether this is an Iceberg table that only its catalog can read: the directory does not
    /// say which version is committed.
    pub(crate) fn needs_catalog(&self) -> bool {
        if self.reader != ICEBERG_READER {
            return false;
        }
        let meta_dir = self.path.join("metadata");
        let hint = meta_dir.join("version-hint.text");
        if let Ok(meta) = fs::symlink_metadata(&hint)
            && !meta.file_type().is_file()
        {
            return false;
        }
        find_latest_metadata_file_with_version(&meta_dir)
            .is_err_and(|e| e.code == ErrorCode::InvalidSql)
    }

    /// Copies this dataset into one temporary `.goose` file, which can be uploaded.
    pub(crate) fn pack(&self) -> exn::Result<tempfile::NamedTempFile, CliError> {
        let file = tempfile::Builder::new()
            .prefix(".goose-upload-")
            .suffix(".goose")
            .tempfile()
            .map_err(crate::repl::output_error)?;
        let target = file.path().to_string_lossy().replace('\'', "''");
        let db = Database::open(":memory:", DatabaseOptions::default())
            .map_err(CliError::from_dataframe)?;
        let mut stream = db
            .query(
                &format!(
                    "COPY (SELECT * FROM {}) TO '{target}' WITH (FORMAT GOOSE, OVERWRITE true)",
                    self.sql()?
                ),
                &[],
            )
            .map_err(CliError::from_dataframe)?;
        while stream
            .next_batch()
            .map_err(CliError::from_dataframe)?
            .is_some()
        {}
        Ok(file)
    }
}

struct Listing {
    files: Vec<PathBuf>,
    dirs: Vec<PathBuf>,
    /// Whether a job that writes several files marked this directory as its output.
    committed: bool,
}

/// Lists what a scan of `dir` would read, in name order.
fn list(dir: &Path) -> exn::Result<Listing, CliError> {
    let unreadable =
        |e| CliError::invalid_arg(format!("Cannot list directory '{}': {e}", dir.display()));
    let mut listing = Listing {
        files: Vec::new(),
        dirs: Vec::new(),
        committed: false,
    };
    for entry in fs::read_dir(dir).map_err(unreadable)? {
        let entry = entry.map_err(unreadable)?;
        let kind = entry.file_type().map_err(unreadable)?;
        let name = entry.file_name();
        listing.committed |= name == "_SUCCESS";
        if dataset_layout::should_skip_on_read(&name.to_string_lossy(), kind.is_dir()) {
            continue;
        }
        if kind.is_dir() {
            listing.dirs.push(entry.path());
        } else if kind.is_file() && reader(&entry.path().to_string_lossy()).is_some() {
            listing.files.push(entry.path());
        }
    }
    listing.files.sort();
    listing.dirs.sort();
    Ok(listing)
}

/// The table functions that read the data in `dir` and below it.
fn readers_below_filtered(
    dir: &Path,
    skip_tool_dirs: bool,
) -> exn::Result<BTreeSet<&'static str>, CliError> {
    if check_iceberg_dir(dir)? {
        return Ok(BTreeSet::from([ICEBERG_READER]));
    }
    let listing = list(dir)?;
    let mut readers: BTreeSet<_> = listing
        .files
        .iter()
        .filter_map(|file| reader(&file.to_string_lossy()))
        .collect();
    for sub in &listing.dirs {
        if skip_tool_dirs && crate::local_scan::is_tool_dir(sub) {
            continue;
        }
        readers.extend(readers_below_filtered(sub, skip_tool_dirs)?);
    }
    Ok(readers)
}

/// Lists raw data-file readers below `dir` without treating Iceberg directories as opaque,
/// matching `goose-io`'s recursive file expansion.
fn raw_file_readers_below(dir: &Path) -> exn::Result<BTreeSet<&'static str>, CliError> {
    let listing = list(dir)?;
    let mut readers: BTreeSet<_> = listing
        .files
        .iter()
        .filter_map(|file| reader(&file.to_string_lossy()))
        .collect();
    for sub in &listing.dirs {
        readers.extend(raw_file_readers_below(sub)?);
    }
    Ok(readers)
}

/// Whether any tool directory below `dir` (such as `target/` or `node_modules/`, which `goose-io`'s
/// recursive directory readers do not skip) holds physical data files matching `reader_fn`.
pub(crate) fn has_tool_dir_conflict(
    dir: &Path,
    reader_fn: &'static str,
) -> exn::Result<bool, CliError> {
    let listing = list(dir)?;
    for sub in &listing.dirs {
        if crate::local_scan::is_tool_dir(sub) {
            if raw_file_readers_below(sub)?.contains(reader_fn) {
                return Ok(true);
            }
        } else if has_tool_dir_conflict(sub, reader_fn)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn is_partition_dir(dir: &Path) -> bool {
    dir.file_name()
        .is_some_and(|name| dataset_layout::is_hive_partition_dir(&name.to_string_lossy()))
}

/// Whether `file` is named as one part of a larger output, such as `part-0.csv`.
fn is_part_file(file: &Path) -> bool {
    let Some(name) = file.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    let numbered = name
        .strip_prefix("part")
        .and_then(|rest| rest.strip_prefix(['-', '_', '.']))
        .is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_digit()));
    let stem = name.rsplit_once('.').map_or(name, |(stem, _)| stem);
    numbered || dataset_layout::is_goose_writer_part_stem(stem)
}

/// Finds every dataset at or below `root`, each at the path its table function takes. Iceberg
/// tables, partitioned directories and directories of part files are one dataset each. Any other
/// data file stands alone.
pub fn discover(root: &Path) -> exn::Result<Vec<Dataset>, CliError> {
    let mut found = Vec::new();
    discover_into(root, &mut found)?;
    found.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(found)
}

fn discover_into(dir: &Path, found: &mut Vec<Dataset>) -> exn::Result<(), CliError> {
    let whole = |reader| Dataset {
        path: dir.to_owned(),
        reader,
    };
    if check_iceberg_dir(dir)? {
        found.push(whole(ICEBERG_READER));
        return Ok(());
    }
    let listing = list(dir)?;
    let partition_dirs: Vec<&PathBuf> = listing
        .dirs
        .iter()
        .filter(|sub| is_partition_dir(sub))
        .collect();
    if !partition_dirs.is_empty() && listing.files.is_empty() {
        let mut partition_readers = BTreeSet::new();
        for sub in &partition_dirs {
            partition_readers.extend(readers_below_filtered(sub, true)?);
        }
        let mut non_partition_has_data = false;
        for sub in &listing.dirs {
            if !is_partition_dir(sub)
                && !crate::local_scan::is_tool_dir(sub)
                && !readers_below_filtered(sub, true)?.is_empty()
            {
                non_partition_has_data = true;
                break;
            }
        }
        if !non_partition_has_data
            && partition_readers.len() == 1
            && let Some(&reader) = partition_readers.iter().next()
            && reader != ICEBERG_READER
            && supports_hive_partitions(reader)
            && !has_tool_dir_conflict(dir, reader)?
        {
            found.push(whole(reader));
            return Ok(());
        }
    }
    let before = found.len();
    for sub in &listing.dirs {
        if !crate::local_scan::is_tool_dir(sub) {
            discover_into(sub, found)?;
        }
    }
    let files = listing
        .files
        .iter()
        .map(|file| Dataset::file(file))
        .collect::<Result<Vec<_>, _>>()?;
    match files.split_first() {
        Some((first, rest))
            if found.len() == before
                && rest.iter().all(|file| file.reader == first.reader)
                && (listing.committed || files.iter().all(|file| is_part_file(&file.path)))
                && !has_tool_dir_conflict(dir, first.reader)? =>
        {
            found.push(whole(first.reader));
        }
        _ => found.extend(files),
    }
    Ok(())
}
