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

//! Pure `sans-IO` dataset layout classification, Hive partition path codec, and partition layout
//! single source of truth for open-table interoperability.
//!
//! This module performs zero filesystem, network, or async runtime I/O. Every reader, sink,
//! purger, and catalog pointer in `goose-io` routes directory entry classification, Hive partition
//! escaping/unescaping, CAS partition column persistence, and `PathOnlyHive` vs `InFileAndPath`
//! schema reconciliation through these functions.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use crate::IoError;
use crate::percent;

/// Standard Hive sentinel directory segment representing a `SQL NULL` partition value.
pub const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Table property key persisting declared partition columns in CAS generic table pointers.
pub const CAS_PARTITION_COLUMNS_PROPERTY: &str = "goose.partition_columns";

/// Canonical list of every built-in readable/writable data file extension recognized by
/// `goose-io` and CLI dataset commands (including `.parq`/`.pq` Parquet aliases and `.ndjson`
/// JSONL alias).
pub const DATA_FILE_EXTENSIONS: &[&str] = &[
    "parquet", "parq", "pq", "avro", "csv", "tsv", "json", "jsonl", "ndjson", "goose",
];

/// Canonical list of single-file data extensions exposed as SQL tables by `Directory` catalog
/// mounts (`SHOW TABLES` and `SELECT`), intentionally excluding `.json` so project/config JSON
/// files are not advertised as SQL tables.
pub const DIRECTORY_CATALOG_EXTENSIONS: &[&str] = &[
    "parquet", "parq", "pq", "csv", "tsv", "jsonl", "ndjson", "goose",
];

/// Returns `true` when `ext` (without a leading dot) is a built-in `Directory` catalog table
/// file extension.
pub fn is_directory_catalog_extension(ext: &str) -> bool {
    DIRECTORY_CATALOG_EXTENSIONS
        .iter()
        .any(|candidate| ext.eq_ignore_ascii_case(candidate))
}

/// Catalog-managed generic table pointer property marking directory ownership.
pub const CAS_MANAGED_LOCATION_PROPERTY: &str = "goose.catalog.managed_location";

/// Returns `true` when `key` is an internal catalog-managed generic table pointer property
/// (`goose.partition_columns` or `goose.catalog.managed_location`) that must not be exposed as
/// user `WITH (...)` metadata or overwritten via user `ALTER TABLE` / `CREATE TABLE` properties.
pub fn is_reserved_generic_table_property(key: &str) -> bool {
    matches!(
        key,
        CAS_PARTITION_COLUMNS_PROPERTY | CAS_MANAGED_LOCATION_PROPERTY
    )
}

/// Classification of a single directory entry inside a dataset root or Hive partition subtree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatasetEntryKind {
    /// Valid Hive `key=value` partition directory (including `_`-prefixed column names such as
    /// `_dt=2026-01-01/` and `_tenant=a/`).
    HivePartitionDir,
    /// Foreign table-format transaction/control directory (`_delta_log`, `.hoodie`,
    /// `_spark_metadata`, `.git`, or Iceberg `metadata`) — strictly fail-closed on overwrite/purge.
    ForeignTableControlDir,
    /// Benign marker, checksum, directory placeholder, or staging artifact emitted by external
    /// engines — ignored on read and safely swept on verified overwrite/purge.
    ForeignBenignSidecar,
    /// Goose internal advisory lock sidecar (`.<name>.lock`, `.goose-lock-*`).
    GooseLockSidecar,
    /// Owned dataset data file matching the expected dataset extension.
    DataFile,
    /// Unrecognized file or directory — strictly fail-closed on overwrite/purge.
    ForeignUnknown,
}

impl DatasetEntryKind {
    /// Returns `true` when an overwrite or purge must refuse to destroy the directory because of
    /// this entry.
    pub const fn blocks_destructive_write(self) -> bool {
        matches!(self, Self::ForeignTableControlDir | Self::ForeignUnknown)
    }

    /// Returns `true` when this entry is a benign or internal sidecar that may be swept once the
    /// entire dataset tree has been validated free of blocking entries.
    pub const fn is_sweepable_sidecar(self) -> bool {
        matches!(self, Self::ForeignBenignSidecar | Self::GooseLockSidecar)
    }
}

/// How partition column values are physically represented across files and Hive path segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionColumnEncoding {
    /// Partition columns exist both inside each data file and in Hive `key=value` directory names
    /// (Goose default).
    InFileAndPath,
    /// Partition columns exist only in Hive `key=value` directory names and are omitted from
    /// physical data files (typical external Hive/Parquet writer layout).
    PathOnlyHive,
    /// Directory mixes files that physically store partition columns with files that omit them.
    Mixed,
}

/// Single-source-of-truth partition specification merged from CAS metadata and path discovery.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PartitionLayoutSpec {
    /// Ordered canonical partition column names.
    pub columns: Vec<String>,
    /// Physical vs path-only encoding observed across backing files, if any files were inspected.
    pub encoding: Option<PartitionColumnEncoding>,
}

impl PartitionLayoutSpec {
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Merges catalog-persisted partition columns with path-discovered Hive partition keys in a
    /// single deterministic order (catalog columns first, followed by any additional path keys,
    /// deduplicated case-insensitively).
    pub fn merge(
        cas_columns: &[String],
        discovered_path_columns: &[String],
        encoding: Option<PartitionColumnEncoding>,
    ) -> Self {
        let mut columns = Vec::with_capacity(cas_columns.len() + discovered_path_columns.len());
        let mut seen = BTreeSet::new();
        for name in cas_columns.iter().chain(discovered_path_columns.iter()) {
            let folded = name.to_ascii_lowercase();
            if !name.is_empty() && seen.insert(folded) {
                columns.push(name.clone());
            }
        }
        Self { columns, encoding }
    }
}

/// Validated append plan derived from an existing dataset layout and incoming write schema.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AppendSchemaDecision {
    /// Effective partition columns that new part files should route under.
    pub effective_partition_by: Vec<String>,
    /// When `true`, partition columns should be stripped from newly written physical Parquet files
    /// so appended parts preserve an existing `PathOnlyHive` physical schema.
    pub strip_partition_columns_in_file: bool,
}

/// Returns `true` for foreign table-format control/transaction directories that must never be
/// silently destroyed by `INSERT OVERWRITE` or `DROP TABLE ... PURGE`.
pub fn is_foreign_table_control_dir(name: &str) -> bool {
    matches!(name, "_delta_log" | ".hoodie" | "_spark_metadata" | ".git")
}

/// Returns `true` for Iceberg table metadata markers inside a `metadata/` directory.
pub fn is_iceberg_metadata_marker(name: &str) -> bool {
    name == "version-hint.text"
        || name.ends_with(".metadata.json")
        || name
            .strip_prefix('v')
            .and_then(|rest| rest.strip_suffix(".metadata.json"))
            .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
}

/// Returns `true` for Goose internal lock sidecar files (`.<name>.lock` or `.goose-lock-*`).
pub fn is_goose_lock_sidecar(name: &str, is_dir: bool) -> bool {
    if is_dir {
        return false;
    }
    name.starts_with(".goose-lock-")
        || (name.starts_with('.') && name.ends_with(".lock") && name.len() > ".lock".len() + 1)
}

/// Returns `true` for Goose active staging directories (`.goose-tmp-*`, `.goose-commit-*`).
pub fn is_goose_staging_dir(name: &str, is_dir: bool) -> bool {
    is_dir && (name.starts_with(".goose-tmp-") || name.starts_with(".goose-commit-"))
}

/// Returns `true` for recognized benign foreign engine sidecars, checksums, directory markers,
/// and staging directories.
///
/// Note: `$folder$` markers are only benign when empty (0 bytes); callers inspecting file lengths
/// must also check [`is_benign_folder_marker`].
pub fn is_foreign_benign_sidecar(name: &str, is_dir: bool) -> bool {
    if name.ends_with("$folder$") {
        return true;
    }
    if is_dir {
        return name == "_temporary";
    }
    matches!(
        name,
        "_SUCCESS" | "_metadata" | "_common_metadata" | ".DS_Store"
    ) || name
        .strip_prefix("_committed_")
        .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
        || name
            .strip_prefix("_started_")
            .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
        || name.starts_with("._")
        || name.ends_with("._COPYING_")
        || (name.starts_with('.') && name.ends_with(".crc") && name.len() > ".crc".len() + 1)
}

/// Returns `true` when a `$folder$` S3 directory placeholder is empty (0 bytes) and therefore safe
/// to sweep during overwrite/purge. Non-empty `$folder$` files are treated fail-closed as unknown.
pub fn is_benign_folder_marker(name: &str, is_dir: bool, byte_len: u64) -> bool {
    name.ends_with("$folder$") && !is_dir && byte_len == 0
}

/// Returns `true` when `name` is a valid Hive partition column name.
///
/// Allows underscore-prefixed columns such as `_dt` and `_tenant`, while rejecting empty names,
/// dot-prefixed hidden names, the reserved `__HIVE_DEFAULT_PARTITION__` sentinel, and `$folder$`
/// directory placeholders.
pub fn is_valid_partition_column_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && name != HIVE_DEFAULT_PARTITION
        && !name.ends_with("$folder$")
}

/// Returns `true` when `dir` is a valid Hive `key=value` partition directory segment.
///
/// Underscore-prefixed partition keys (`_dt=2026-01-01`, `_tenant=a`) and literal `=` inside the
/// value (`k=a=b`) are accepted; dot-prefixed segments (`.archive=1`),
/// `__HIVE_DEFAULT_PARTITION__=...`, S3 directory markers (`*$folder$`), and foreign control dirs
/// are rejected.
pub fn is_hive_partition_dir(dir: &str) -> bool {
    if dir.is_empty()
        || dir.ends_with("$folder$")
        || is_foreign_table_control_dir(dir)
        || is_foreign_benign_sidecar(dir, true)
        || is_goose_staging_dir(dir, true)
    {
        return false;
    }
    let Some((raw_key, _raw_value)) = dir.split_once('=') else {
        return false;
    };
    if raw_key.is_empty() || raw_key.starts_with('.') {
        return false;
    }
    let decoded_key = unescape_hive_path_name(raw_key);
    is_valid_partition_column_name(&decoded_key)
}

/// Returns `true` when a directory entry should be skipped during recursive dataset read scans.
///
/// Preserves underscore-prefixed Hive partition directories (`_dt=2026-01-01/`) while skipping
/// foreign control directories, benign sidecars, lock files, hidden dotfiles, and non-partition
/// underscore entries.
pub fn should_skip_on_read(name: &str, is_dir: bool) -> bool {
    if is_dir {
        if is_foreign_table_control_dir(name)
            || is_foreign_benign_sidecar(name, true)
            || is_goose_staging_dir(name, true)
        {
            return true;
        }
        if name.starts_with('.') {
            return true;
        }
        if name.starts_with('_') {
            return !is_hive_partition_dir(name);
        }
        false
    } else {
        is_foreign_benign_sidecar(name, false)
            || is_goose_lock_sidecar(name, false)
            || name.starts_with(['.', '_'])
    }
}

/// Returns `true` when a relative path (directory segments + leaf filename) contains any segment
/// that should be ignored during dataset read discovery.
pub fn should_skip_relative_path_on_read(relative: &str, leaf_is_dir: bool) -> bool {
    let mut parts = relative.split('/').filter(|s| !s.is_empty()).peekable();
    while let Some(part) = parts.next() {
        let is_dir = if parts.peek().is_some() {
            true
        } else {
            leaf_is_dir
        };
        if should_skip_on_read(part, is_dir) {
            return true;
        }
    }
    false
}

/// Returns `true` when `name` uses Goose native `.goose` markers that must not be treated as a
/// foreign format's data file.
pub fn is_native_goose_component(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".goose") || lower.contains(".goose.") || lower.starts_with(".goose-")
}

/// Case-insensitive extension comparison (including `.pq`/`.parq` aliases for `.parquet` and
/// `.ndjson` alias for `.jsonl`).
pub fn matches_dataset_extension(ext: &str, expected_ext: &str) -> bool {
    ext.eq_ignore_ascii_case(expected_ext)
        || (expected_ext.eq_ignore_ascii_case("parquet")
            && (ext.eq_ignore_ascii_case("parq") || ext.eq_ignore_ascii_case("pq")))
        || (expected_ext.eq_ignore_ascii_case("jsonl") && ext.eq_ignore_ascii_case("ndjson"))
}

/// Checks whether a filename stem matches Goose's generated
/// `part-<run>-w<w>[-a<attempt>]-d<d>-<seq>` or empty `part-<run>-00000` naming convention.
pub fn is_goose_writer_part_stem(stem: &str) -> bool {
    let Some(part) = stem.strip_prefix("part-") else {
        return false;
    };
    let Some((run, shard)) = part.split_once("-w") else {
        return part.strip_suffix("-00000").is_some_and(is_generated_run_id);
    };
    let Some((worker, rest)) = split_writer_shard(shard) else {
        return false;
    };
    let Some((driver, seq)) = rest.split_once('-') else {
        return false;
    };
    let index = |s: &str| s.parse::<usize>().is_ok_and(|n| n.to_string() == s);
    is_generated_run_id(run)
        && index(worker)
        && index(driver)
        && seq.parse::<usize>().is_ok_and(|n| format!("{n:05}") == seq)
}

/// Separate the worker and driver fields for both ownership checks and run cleanup.
pub fn split_writer_shard(shard: &str) -> Option<(&str, &str)> {
    let (worker, rest) = shard.split_once("-d")?;
    let worker = match worker.split_once("-a") {
        Some((worker, id)) if id.parse::<u64>().is_ok_and(|n| n.to_string() == id) => worker,
        Some(_) => return None,
        None => worker,
    };
    Some((worker, rest))
}

/// Checks the canonical representation produced by `sink::new_run_id`. Caller-supplied
/// staging IDs can be more permissive and do not establish dataset ownership.
pub fn is_generated_run_id(id: &str) -> bool {
    let Some((pid, rest)) = id.split_once('-') else {
        return false;
    };
    let Some((nanos, seq)) = rest.split_once('-') else {
        return false;
    };
    u32::from_str_radix(pid, 16).is_ok_and(|n| format!("{n:x}") == pid)
        && u64::from_str_radix(nanos, 16).is_ok_and(|n| format!("{n:x}") == nanos)
        && seq.parse::<u64>().is_ok_and(|n| n.to_string() == seq)
}

/// Checks whether a root-level filename stem matches standard external multi-part output naming
/// (`part-00000`, `part-00000-<uuid>.c000.snappy`, etc.) with a zero-padded 5+-digit shard index.
pub fn is_external_part_stem(stem: &str) -> bool {
    let Some(rest) = stem.strip_prefix("part-") else {
        return false;
    };
    let seq = rest.split(['-', '.']).next().unwrap_or("");
    seq.len() >= 5 && seq.bytes().all(|b| b.is_ascii_digit())
}

/// Returns `true` when `name` matches Goose's own writer-part ownership naming (used by ancestor
/// guards so ordinary user single-file exports like `part-00001.parquet` are not mistaken for
/// Goose-owned multi-part outputs).
pub fn is_goose_owned_dataset_file(name: &str, in_partition_dir: bool, expected_ext: &str) -> bool {
    if name.starts_with(['.', '_']) || name.ends_with("._COPYING_") || name.ends_with("$folder$") {
        return false;
    }
    let Some((stem, ext)) = name.rsplit_once('.') else {
        return false;
    };
    if stem.is_empty() {
        return false;
    }
    if in_partition_dir {
        matches_dataset_extension(ext, expected_ext)
            && (expected_ext.eq_ignore_ascii_case("goose") || !is_native_goose_component(name))
    } else {
        matches_dataset_extension(ext, expected_ext)
            && (expected_ext.eq_ignore_ascii_case("goose") || !is_native_goose_component(name))
            && is_goose_writer_part_stem(stem)
    }
}

/// Returns `true` when `name` is an owned data file for `expected_ext`, accepting both Goose
/// generated parts and standard external multi-part names (`part-00000...`) at root, and any
/// non-hidden data file inside a Hive partition directory.
pub fn is_owned_dataset_file(name: &str, in_partition_dir: bool, expected_ext: &str) -> bool {
    if is_goose_owned_dataset_file(name, in_partition_dir, expected_ext) {
        return true;
    }
    if in_partition_dir
        || name.starts_with(['.', '_'])
        || name.ends_with("._COPYING_")
        || name.ends_with("$folder$")
    {
        return false;
    }
    let Some((stem, ext)) = name.rsplit_once('.') else {
        return false;
    };
    !stem.is_empty()
        && matches_dataset_extension(ext, expected_ext)
        && (expected_ext.eq_ignore_ascii_case("goose") || !is_native_goose_component(name))
        && is_external_part_stem(stem)
}

/// Classifies a single directory entry within a dataset directory.
pub fn classify_entry(
    name: &str,
    is_dir: bool,
    in_partition_dir: bool,
    expected_ext: Option<&str>,
) -> DatasetEntryKind {
    if is_dir && is_foreign_table_control_dir(name) {
        return DatasetEntryKind::ForeignTableControlDir;
    }
    if is_goose_lock_sidecar(name, is_dir) {
        return DatasetEntryKind::GooseLockSidecar;
    }
    if is_foreign_benign_sidecar(name, is_dir) {
        return DatasetEntryKind::ForeignBenignSidecar;
    }
    if is_dir && is_hive_partition_dir(name) {
        return DatasetEntryKind::HivePartitionDir;
    }
    if !is_dir
        && let Some(ext) = expected_ext
        && is_owned_dataset_file(name, in_partition_dir, ext)
    {
        return DatasetEntryKind::DataFile;
    }
    DatasetEntryKind::ForeignUnknown
}

/// Classifies a relative path (slash-separated, below a dataset root) for overwrite or purge
/// safety validation across both local directory walks and remote object listings.
pub fn classify_relative_entry(
    relative: &str,
    is_dir: bool,
    expected_ext: &str,
) -> DatasetEntryKind {
    let segs: Vec<&str> = relative.split('/').filter(|s| !s.is_empty()).collect();
    let Some((&leaf, parents)) = segs.split_last() else {
        return DatasetEntryKind::ForeignUnknown;
    };
    if parents.first().copied() == Some("metadata") && (is_dir || is_iceberg_metadata_marker(leaf))
    {
        return DatasetEntryKind::ForeignTableControlDir;
    }
    for (idx, &parent) in parents.iter().enumerate() {
        if is_foreign_table_control_dir(parent) {
            return DatasetEntryKind::ForeignTableControlDir;
        }
        if is_foreign_benign_sidecar(parent, true) {
            // Everything nested under `_temporary/` or `*$folder$` is benign staging output.
            return DatasetEntryKind::ForeignBenignSidecar;
        }
        if idx == 0 && parent == "metadata" {
            return DatasetEntryKind::ForeignUnknown;
        }
        if !is_hive_partition_dir(parent) {
            return DatasetEntryKind::ForeignUnknown;
        }
    }
    if parents.is_empty() && is_dir && leaf == "metadata" {
        // Callers check Iceberg metadata markers explicitly; treat bare `metadata` dir fail-closed.
        return DatasetEntryKind::ForeignTableControlDir;
    }
    classify_entry(leaf, is_dir, !parents.is_empty(), Some(expected_ext))
}

/// Produces a clear, actionable fail-closed error when a destructive operation encounters a
/// blocking entry in a dataset directory.
pub fn destructive_entry_error(kind: DatasetEntryKind, display_path: &str) -> IoError {
    match kind {
        DatasetEntryKind::ForeignTableControlDir => IoError::cas_conflict(format!(
            "Cannot overwrite dataset directory containing foreign table control directory '{display_path}'"
        )),
        _ => IoError::cas_conflict(format!(
            "Cannot overwrite dataset directory containing '{display_path}'"
        )),
    }
}

/// Percent-encodes a Hive partition key or value using uppercase `%XX` escapes for every byte
/// outside `[A-Za-z0-9-_.]` (escaping `:`, `/`, `=`, `%`, space, control characters, and UTF-8).
pub fn escape_hive_path_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            out.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// Encodes an optional Hive partition scalar string into its on-disk path component.
///
/// Maps `None` (`SQL NULL`) to `__HIVE_DEFAULT_PARTITION__` and escapes a literal
/// `"__HIVE_DEFAULT_PARTITION__"` string as `"%5F_HIVE_DEFAULT_PARTITION__"` so it round-trips
/// losslessly without colliding with `SQL NULL`.
pub fn escape_hive_partition_value(value: Option<&str>) -> String {
    match value {
        None => HIVE_DEFAULT_PARTITION.to_owned(),
        Some(raw) if raw == HIVE_DEFAULT_PARTITION => format!("%5F{}", &raw[1..]),
        Some(raw) => escape_hive_path_name(raw),
    }
}

/// Decodes a percent-escaped Hive path component in a single pass (`+` stays literal, malformed
/// `%` / `%2` / `%ZZ` sequences stay literal, and invalid decoded UTF-8 preserves `encoded`
/// verbatim rather than injecting replacement characters).
pub fn unescape_hive_path_name(encoded: &str) -> String {
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| encoded.to_owned())
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Parses a single `key=value` Hive directory segment into `(decoded_key, Option<decoded_value>)`.
///
/// - When `remote_uri_encoded` is `true`, strips one URI percent-encoding layer first so double-
///   encoded cloud object keys decode identically to local paths.
/// - Returns `None` for non-partition segments, S3 `$folder$` placeholders, dot-prefixed keys, or
///   the reserved `__HIVE_DEFAULT_PARTITION__` key name.
/// - Maps `__HIVE_DEFAULT_PARTITION__` to `Some((key, None))` (`SQL NULL`).
/// - Maps an empty suffix (`k=`) to `Some((key, Some("")))` (empty string, distinct from NULL).
/// - Preserves literal `"%5F_HIVE_DEFAULT_PARTITION__"` as `Some((key,
///   Some("__HIVE_DEFAULT_PARTITION__")))`.
pub fn parse_hive_segment(
    segment: &str,
    remote_uri_encoded: bool,
) -> Option<(String, Option<String>)> {
    if segment.is_empty()
        || segment.ends_with("$folder$")
        || is_foreign_table_control_dir(segment)
        || is_foreign_benign_sidecar(segment, true)
        || is_goose_staging_dir(segment, true)
    {
        return None;
    }
    let decoded_remote;
    let seg = if remote_uri_encoded && segment.contains('%') {
        decoded_remote = percent::decode_lossy(segment);
        decoded_remote.as_str()
    } else {
        segment
    };
    let (raw_key, raw_val) = seg.split_once('=')?;
    if raw_key.is_empty() || raw_key.starts_with('.') {
        return None;
    }
    let key = unescape_hive_path_name(raw_key);
    if !is_valid_partition_column_name(&key) {
        return None;
    }
    let val = if raw_val == HIVE_DEFAULT_PARTITION {
        None
    } else if raw_val.is_empty() {
        Some(String::new())
    } else {
        Some(unescape_hive_path_name(raw_val))
    };
    Some((key, val))
}

/// Validates that Hive partition key hierarchies across all files in a dataset are consistent.
///
/// Rejects:
/// - Duplicate partition keys within a single file's path (e.g. `dt=2026-01-01/DT=2026-01-02/`).
/// - Inconsistent partition depth, key names, or key ordering across files whenever any missing key
///   is virtual (not stored physically inside the non-conforming file).
pub fn validate_hive_key_hierarchy(
    per_file_keys: &[Vec<String>],
    per_file_has_duplicate: &[bool],
    virtual_key_names_lower: &BTreeSet<String>,
) -> exn::Result<(), IoError> {
    if per_file_has_duplicate.iter().any(|&dup| dup) {
        exn::bail!(IoError::invalid_sql(
            "Inconsistent Hive partition layout: duplicate partition key in directory path"
        ));
    }
    if per_file_keys.len() <= 1 || virtual_key_names_lower.is_empty() {
        return Ok(());
    }
    let expected = per_file_keys
        .iter()
        .find(|keys| !keys.is_empty())
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if expected.is_empty() {
        return Ok(());
    }
    for keys in per_file_keys {
        if keys.as_slice() != expected {
            exn::bail!(IoError::invalid_sql(format!(
                "Inconsistent Hive partition layout across files: expected {:?}, found {:?}",
                expected, keys
            )));
        }
    }
    Ok(())
}

/// Serializes CAS generic table partition columns into the canonical table-property JSON array.
pub fn encode_cas_partition_columns(columns: &[String]) -> Option<String> {
    if columns.is_empty() {
        return None;
    }
    serde_json::to_string(columns).ok()
}

/// Reads persisted partition column names from a CAS generic table pointer's properties map.
pub fn decode_cas_partition_columns(properties: &BTreeMap<String, String>) -> Vec<String> {
    properties
        .get(CAS_PARTITION_COLUMNS_PROPERTY)
        .map(|raw| parse_partition_columns(raw))
        .unwrap_or_default()
}

/// Reads the partition columns of a dataset from the footer of one of its Parquet files.
pub(crate) fn decode_footer_partition_columns(
    metadata: &parquet::file::metadata::ParquetMetaData,
) -> Vec<String> {
    metadata
        .file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .find(|entry| entry.key == CAS_PARTITION_COLUMNS_PROPERTY)
        .and_then(|entry| entry.value.as_deref())
        .map(parse_partition_columns)
        .unwrap_or_default()
}

fn parse_partition_columns(raw: &str) -> Vec<String> {
    serde_json::from_str::<Vec<String>>(raw)
        .unwrap_or_default()
        .into_iter()
        .filter(|name| !name.is_empty())
        .collect()
}

/// Determines how Hive partition columns are stored across a dataset's physical file schemas.
pub fn detect_partition_encoding(
    file_schemas: &[&Schema],
    path_partition_keys: &[String],
) -> Option<PartitionColumnEncoding> {
    if file_schemas.is_empty() || path_partition_keys.is_empty() {
        return None;
    }
    let mut all_present = true;
    let mut all_absent = true;
    for schema in file_schemas {
        for key in path_partition_keys {
            if schema.index_of(key).is_some() {
                all_absent = false;
            } else {
                all_present = false;
            }
        }
    }
    Some(match (all_present, all_absent) {
        (true, false) => PartitionColumnEncoding::InFileAndPath,
        (false, true) => PartitionColumnEncoding::PathOnlyHive,
        _ => PartitionColumnEncoding::Mixed,
    })
}

/// Whether values of `written` can be appended into a text column that sampled as `sampled`
/// without corrupting later scans. Text does not record a type, so an integer column of any
/// compatible width samples as `Int64` / `UInt64` / `Decimal(20, 0)`, for example.
pub fn text_column_accepts(sampled: &DataType, written: &DataType, is_jsonl: bool) -> bool {
    use DataType as T;
    if *sampled == T::Null {
        return true;
    }
    if sampled == written {
        return !(is_jsonl && *sampled == T::Decimal(20, 0));
    }
    if is_jsonl && *sampled == T::Variant {
        return true;
    }
    match written {
        T::Int8 | T::Int16 | T::Int32 | T::Int64 => {
            matches!(sampled, T::Int64 | T::Decimal(20, 0))
        }
        T::UInt8 | T::UInt16 | T::UInt32 => {
            matches!(sampled, T::Int64 | T::UInt64 | T::Decimal(20, 0))
        }
        T::UInt64 => matches!(sampled, T::UInt64 | T::Decimal(20, 0)),
        T::Float32 => *sampled == T::Float64,
        T::Decimal(p, 0) if *p <= 18 => matches!(sampled, T::Int64 | T::Decimal(20, 0)),
        T::Decimal(p, 0) if *p <= 20 => !is_jsonl && *sampled == T::Decimal(20, 0),
        T::Decimal(p, s) if *s > 0 => {
            (*p <= 15 && *sampled == T::Float64)
                || matches!(
                    sampled,
                    T::Decimal(sp, ss)
                        if sp >= p
                            && ss >= s
                            && (i16::from(*sp) - i16::from(*ss)) >= (i16::from(*p) - i16::from(*s))
                )
        }
        T::Binary => *sampled == T::Utf8,
        T::Variant => !is_jsonl && *sampled == T::Utf8,
        _ => false,
    }
}

/// Projects `schema` to its non-partition physical columns (case-insensitive match against
/// `partition_columns`).
pub fn project_non_partition_schema(schema: &Schema, partition_columns: &[String]) -> Schema {
    if partition_columns.is_empty() {
        return schema.clone();
    }
    let part_set: BTreeSet<String> = partition_columns
        .iter()
        .map(|name| name.to_ascii_lowercase())
        .collect();
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .filter(|field| !part_set.contains(&field.name.to_ascii_lowercase()))
        .cloned()
        .collect();
    Schema::new(fields)
}

/// Validates an incoming `APPEND` write schema against an existing dataset's logical schema,
/// physical file schema, and [`PartitionLayoutSpec`].
///
/// - For `PathOnlyHive` datasets (e.g. external Spark/PyArrow Hive tables where partition columns
///   live only in directory names), validates the incoming non-partition columns against the
///   existing physical schema, verifies all partition columns are present in the incoming schema,
///   and directs the sink writer to omit partition columns from the newly written part files so the
///   directory stays physically homogeneous.
/// - For `InFileAndPath` and unpartitioned datasets, validates full physical schema compatibility.
/// - Reports mismatches with `ErrorCode::TypeMismatch` (never `DataCorruption`).
pub fn validate_append_schema(
    existing_logical: &Schema,
    existing_physical: &Schema,
    existing_layout: &PartitionLayoutSpec,
    incoming: &Schema,
    requested_partition_by: &[String],
    label: &str,
) -> exn::Result<AppendSchemaDecision, IoError> {
    if !requested_partition_by.is_empty() && !existing_layout.columns.is_empty() {
        let same_parts = requested_partition_by.len() == existing_layout.columns.len()
            && requested_partition_by
                .iter()
                .zip(existing_layout.columns.iter())
                .all(|(a, b)| a.eq_ignore_ascii_case(b));
        if !same_parts {
            exn::bail!(IoError::type_mismatch(format!(
                "{label} APPEND partition columns {:?} do not match existing dataset partition columns {:?}",
                requested_partition_by, existing_layout.columns
            )));
        }
    }

    let effective_partition_by = if !existing_layout.columns.is_empty() {
        existing_layout.columns.clone()
    } else {
        requested_partition_by.to_vec()
    };

    if matches!(
        existing_layout.encoding,
        Some(PartitionColumnEncoding::PathOnlyHive | PartitionColumnEncoding::Mixed)
    ) && !effective_partition_by.is_empty()
    {
        for col in &effective_partition_by {
            let Some(inc_idx) = incoming.index_of(col) else {
                exn::bail!(IoError::type_mismatch(format!(
                    "{label} APPEND schema is missing partition column '{col}' required by existing dataset"
                )));
            };
            if let Some(ex_idx) = existing_logical.index_of(col) {
                let expected_field = existing_logical.field(ex_idx);
                let actual_field = incoming.field(inc_idx);
                if expected_field.data_type != actual_field.data_type {
                    exn::bail!(IoError::type_mismatch(format!(
                        "{label} APPEND partition column '{col}' type mismatch: expected {}, got {}",
                        expected_field.data_type.sql_name(),
                        actual_field.data_type.sql_name()
                    )));
                }
                if !expected_field.nullable && actual_field.nullable {
                    exn::bail!(IoError::type_mismatch(format!(
                        "{label} APPEND partition column '{col}' nullability mismatch: expected NOT NULL, got nullable"
                    )));
                }
            }
        }
        let incoming_physical = project_non_partition_schema(incoming, &effective_partition_by);
        let existing_non_part =
            project_non_partition_schema(existing_physical, &effective_partition_by);
        if !existing_non_part.same_layout(&incoming_physical) {
            exn::bail!(IoError::type_mismatch(format!(
                "{label} APPEND schema does not match existing dataset physical columns: expected {}, got {}",
                format_schema_brief(&existing_non_part),
                format_schema_brief(&incoming_physical)
            )));
        }
        return Ok(AppendSchemaDecision {
            effective_partition_by,
            strip_partition_columns_in_file: !incoming_physical.is_empty(),
        });
    }

    if !existing_physical.same_layout(incoming) && !existing_logical.same_layout(incoming) {
        exn::bail!(IoError::type_mismatch(format!(
            "{label} APPEND schema does not match the existing dataset: expected {}, got {}",
            format_schema_brief(existing_logical),
            format_schema_brief(incoming)
        )));
    }

    Ok(AppendSchemaDecision {
        effective_partition_by,
        strip_partition_columns_in_file: false,
    })
}

fn format_schema_brief(schema: &Schema) -> String {
    let cols: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| format!("{}: {}", f.name, f.data_type.sql_name()))
        .collect();
    format!("({})", cols.join(", "))
}

/// Returns `true` when an ancestor directory of a Hive-shaped path already contains evidence of an
/// existing dataset: Iceberg metadata markers, root-level data files, or non-empty Hive partition
/// subdirectories.
///
/// An empty brand-new directory tree (such as `dir/dt=2026-01-01/` before its first `COPY TO`
/// export) returns `false` so first-time file export succeeds.
pub fn ancestor_has_existing_dataset(
    has_iceberg_metadata: bool,
    has_root_data_file: bool,
    has_non_empty_hive_partition: bool,
) -> bool {
    has_iceberg_metadata || has_root_data_file || has_non_empty_hive_partition
}
