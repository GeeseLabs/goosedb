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

//! Glob expansion (`*`, `?`, `**`) across local filesystem and remote cloud object-storage URIs,
//! plus virtual Hive partition (`key=value`) column synthesis and pre-I/O partition pruning.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;

use goose_function::stats::ColumnStats;
use goose_function::stats::can_prune_with_filters;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;

use crate::IoError;
use crate::credentials::StorageCredentials;
pub use crate::dataset_layout::HIVE_DEFAULT_PARTITION;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;

/// Entries skipped during recursive dataset discovery, including staging paths.
///
/// Preserves underscore-prefixed Hive partition directories (`_dt=2026-01-01/`, `_tenant=a/`)
/// while skipping dotfiles, non-partition underscore directories, and foreign benign sidecars.
pub fn hidden_entry(name: &str) -> bool {
    if crate::dataset_layout::is_hive_partition_dir(name) {
        return false;
    }
    crate::dataset_layout::should_skip_on_read(name, false)
}

/// One concrete file URI/path produced by glob or directory expansion, paired with the scan root
/// used to extract relative `key=value` Hive partition directory segments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpandedFile {
    pub uri: String,
    pub scan_root: Option<String>,
}

/// Virtual Hive partition columns discovered from `key=value` directory segments.
#[derive(Debug, Clone, Default)]
pub struct HivePartitionSpec {
    pub fields: Vec<Field>,
    /// Per-file typed scalar values aligned with `fields` (`per_file_values[file_idx][col_idx]`).
    pub per_file_values: Vec<Vec<ScalarValue>>,
}

impl HivePartitionSpec {
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    pub(crate) fn add_filename(&mut self, schema: &mut Schema, keys: &[String]) -> bool {
        if schema
            .fields
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case("filename"))
        {
            return false;
        }
        let field = Field::new("filename", DataType::Utf8, false);
        self.per_file_values.resize_with(keys.len(), Vec::new);
        for (values, key) in self.per_file_values.iter_mut().zip(keys) {
            values.push(ScalarValue::Utf8(redact_uri(key)));
        }
        self.fields.push(field.clone());
        schema.fields.push(field);
        true
    }

    /// Builds a `ColumnStats` slice aligned with `full_schema` (physical columns = `None`,
    /// virtual Hive columns = exact constant `ColumnStats`) and tests whether `filters` prove
    /// zero rows in `file_idx` can match.
    pub fn can_prune_file(
        &self,
        file_idx: usize,
        full_schema: &Schema,
        physical_col_count: usize,
        filters: &[Expr],
    ) -> bool {
        self.can_prune_file_with(file_idx, full_schema, physical_col_count, filters, None)
    }

    /// Like [`Self::can_prune_file`], and also uses `physical_values`: the path values of
    /// columns that belong to the physical schema.
    pub(crate) fn can_prune_file_with(
        &self,
        file_idx: usize,
        full_schema: &Schema,
        physical_col_count: usize,
        filters: &[Expr],
        physical_values: Option<&HashMap<usize, ScalarValue>>,
    ) -> bool {
        if filters.is_empty() {
            return false;
        }
        let virtual_values = self.per_file_values.get(file_idx).into_iter().flatten();
        let values: HashMap<usize, &ScalarValue> = virtual_values
            .enumerate()
            .map(|(idx, value)| (physical_col_count + idx, value))
            .chain(
                physical_values
                    .into_iter()
                    .flatten()
                    .filter(|(_, value)| !matches!(value, ScalarValue::Variant(_)))
                    .map(|(&idx, value)| (idx, value)),
            )
            .collect();
        if values.is_empty() {
            return false;
        }
        let mut stats: Vec<Option<ColumnStats>> = vec![None; full_schema.len()];
        for (&col_idx, &sv) in &values {
            if col_idx < stats.len() {
                if sv.is_null() {
                    stats[col_idx] = Some(ColumnStats {
                        min: None,
                        max: None,
                        null_count: Some(1),
                        nan_count: None,
                    });
                } else {
                    stats[col_idx] = Some(ColumnStats::exact(sv.clone()));
                }
            }
        }
        if can_prune_with_filters(filters, full_schema, &stats) {
            return true;
        }
        // Additional exact check for NULL Hive partitions against non-null comparisons (`col = x`,
        // `col < x`, `col IS NOT NULL`, `col IN (...)`, `col BETWEEN ...`).
        filters
            .iter()
            .any(|expr| hive_null_partition_prunes_expr(expr, full_schema, &values))
    }
}

fn hive_null_partition_prunes_expr(
    expr: &Expr,
    full_schema: &Schema,
    hive_vals: &HashMap<usize, &ScalarValue>,
) -> bool {
    let is_null_hive_col = |mut e: &Expr| -> bool {
        while let Expr::Cast { expr, .. } = e {
            e = expr;
        }
        if let Expr::Column { name, .. } = e
            && let Some(idx) = full_schema.index_of(name)
        {
            return hive_vals.get(&idx).is_some_and(|value| value.is_null());
        }
        false
    };
    match expr {
        Expr::IsNotNull(inner) => is_null_hive_col(inner),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() => is_null_hive_col(left) || is_null_hive_col(right),
        Expr::Between { expr, .. } => is_null_hive_col(expr),
        Expr::InList {
            expr,
            list,
            negated,
        } if !list.is_empty() || !negated => is_null_hive_col(expr),
        _ => false,
    }
}

fn strip_windows_verbatim_prefix(path: &str) -> &str {
    path.strip_prefix(r"\\?\").unwrap_or(path)
}

fn is_windows_drive_prefix(seg: &str) -> bool {
    let bytes = seg.as_bytes();
    bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

pub(crate) fn contains_glob_for(location: &str, windows_paths: bool) -> bool {
    let path_part = if location.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
    }) {
        location.split(['?', '#']).next().unwrap_or(location)
    } else if windows_paths {
        strip_windows_verbatim_prefix(location)
    } else {
        location
    };
    path_part.contains('*') || path_part.contains('?')
}

/// Returns `true` when `location` contains glob wildcards (`*` or `?`), ignoring HTTP(S) query
/// strings on presigned URLs and, on Windows, verbatim (`\\?\`) path prefixes.
pub fn contains_glob(location: &str) -> bool {
    contains_glob_for(location, cfg!(windows))
}

/// Returns `true` when `path` ends with a supported text dataset extension (`.csv`, `.tsv`,
/// `.jsonl`, `.ndjson`).
pub fn is_text_data_extension(path: &str) -> bool {
    crate::text_source::TextFormat::from_location(path).is_some()
}

pub fn data_path(path: &str) -> &str {
    if is_remote_uri(path)
        || path
            .get(..7)
            .is_some_and(|s| s.eq_ignore_ascii_case("file://"))
    {
        path.split(['?', '#']).next().unwrap_or(path)
    } else {
        path
    }
}

/// Returns `true` when `path` ends with a supported Parquet dataset extension (`.parquet`,
/// `.parq`, or `.pq`).
pub fn is_parquet_extension(path: &str) -> bool {
    let clean = data_path(path);
    !clean.ends_with('/')
        && !clean.ends_with('\\')
        && std::path::Path::new(clean)
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| crate::dataset_layout::matches_dataset_extension(ext, "parquet"))
}

/// Returns `true` when `path` ends with `.avro`.
pub fn is_avro_extension(path: &str) -> bool {
    let clean = data_path(path);
    clean
        .rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("avro"))
}

/// Returns `true` when `path` ends with `.parquet`, `.parq`, `.pq`, `.avro`, or a supported text
/// dataset extension.
pub fn is_supported_data_extension(path: &str) -> bool {
    let clean = data_path(path);
    is_parquet_extension(clean) || is_avro_extension(clean) || is_text_data_extension(clean)
}

/// Splits a glob pattern into `(static_root_prefix, relative_glob_pattern)`.
///
/// Examples:
/// - `s3://bucket/logs/dt=2026-11-*/*.parquet` -> `("s3://bucket/logs", "dt=2026-11-*/*.parquet")`
/// - `/tmp/lake/**/*.jsonl` -> `("/tmp/lake", "**/*.jsonl")`
/// - `raw/*.jsonl` -> `("raw", "*.jsonl")`
/// - `*.csv` -> `(".", "*.csv")`
pub fn split_glob_root(pattern: &str) -> (String, String) {
    if let Some(scheme_end) = pattern.find("://") {
        let after_scheme = &pattern[scheme_end + 3..];
        let is_file = pattern[..scheme_end].eq_ignore_ascii_case("file");
        if is_file {
            let local = local_path_from_location(pattern)
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|_| after_scheme.to_owned());
            return split_local_glob_root(&local);
        }
        // Cloud URI: authority (bucket/container) must remain in static root.
        let (authority, rest) = match after_scheme.split_once('/') {
            Some((auth, r)) => (auth, r),
            None => (after_scheme, ""),
        };
        let scheme_auth = format!("{}://{authority}", &pattern[..scheme_end]);
        let segs: Vec<&str> = rest.split('/').collect();
        let first_wild = segs
            .iter()
            .position(|s| s.contains('*') || s.contains('?'))
            .unwrap_or(segs.len());
        let static_part = segs[..first_wild].join("/");
        let rel_pat = segs[first_wild..].join("/");
        let root = if static_part.is_empty() {
            scheme_auth
        } else {
            format!("{scheme_auth}/{static_part}")
        };
        return (root, rel_pat);
    }
    split_local_glob_root(pattern)
}

fn split_local_glob_root(pattern: &str) -> (String, String) {
    split_local_glob_root_for(pattern, cfg!(windows))
}

pub(crate) fn split_local_glob_root_for(pattern: &str, windows_paths: bool) -> (String, String) {
    if !windows_paths {
        let leading_slash = pattern.starts_with('/');
        let trimmed = pattern.trim_start_matches('/');
        let segs: Vec<&str> = trimmed.split('/').collect();
        let first_wild = segs
            .iter()
            .position(|s| s.contains('*') || s.contains('?'))
            .unwrap_or(segs.len());
        let static_segs = &segs[..first_wild];
        let rel_pat = segs[first_wild..].join("/");
        let root = if static_segs.is_empty() {
            if leading_slash {
                "/".to_owned()
            } else {
                ".".to_owned()
            }
        } else if leading_slash {
            format!("/{}", static_segs.join("/"))
        } else {
            static_segs.join("/")
        };
        return (root, rel_pat);
    }

    // Handle Windows verbatim (`\\?\C:\...`, `\\?\UNC\server\share\...`) paths.
    if let Some(rest) = pattern.strip_prefix(r"\\?\") {
        let is_unc = rest.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("UNC"))
            && rest
                .as_bytes()
                .get(3)
                .is_some_and(|b| matches!(b, b'\\' | b'/'));
        let (prefix, body) = if is_unc {
            (r"\\?\UNC\", &rest[4..])
        } else {
            (r"\\?\", rest)
        };
        let segs: Vec<&str> = body.split(['/', '\\']).filter(|s| !s.is_empty()).collect();
        let first_wild = segs
            .iter()
            .position(|s| s.contains('*') || s.contains('?'))
            .unwrap_or(segs.len());
        let static_segs = &segs[..first_wild];
        let rel_pat = segs[first_wild..].join("/");
        let root = if !is_unc
            && static_segs.len() == 1
            && is_windows_drive_prefix(static_segs[0])
            && body
                .as_bytes()
                .get(2)
                .is_some_and(|b| matches!(b, b'\\' | b'/'))
        {
            format!(r"{prefix}{}\", static_segs[0])
        } else {
            format!("{prefix}{}", static_segs.join(r"\"))
        };
        return (root, rel_pat);
    }
    // Handle Windows UNC (`\\server\share\...` or `//server/share/...`) paths.
    if let Some(rest) = pattern
        .strip_prefix(r"\\")
        .or_else(|| pattern.strip_prefix("//"))
    {
        let sep = if pattern.starts_with(r"\\") {
            "\\"
        } else {
            "/"
        };
        let segs: Vec<&str> = rest.split(['/', '\\']).filter(|s| !s.is_empty()).collect();
        let first_wild = segs
            .iter()
            .position(|s| s.contains('*') || s.contains('?'))
            .unwrap_or(segs.len());
        let static_segs = &segs[..first_wild];
        let rel_pat = segs[first_wild..].join("/");
        return (format!("{sep}{sep}{}", static_segs.join(sep)), rel_pat);
    }
    // Handle Windows drive-relative globs like `C:*.csv` without rewriting to `.` or `C:/`.
    let bytes = pattern.as_bytes();
    if bytes.len() >= 2
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && !bytes.get(2).is_some_and(|b| matches!(b, b'/' | b'\\'))
    {
        let drive = &pattern[..2];
        let rest = &pattern[2..];
        let sep = if rest.contains('\\') { "\\" } else { "/" };
        let segs: Vec<&str> = rest.split(['/', '\\']).collect();
        let first_wild = segs
            .iter()
            .position(|s| s.contains('*') || s.contains('?'))
            .unwrap_or(segs.len());
        let static_segs = &segs[..first_wild];
        let rel_pat = segs[first_wild..].join("/");
        let root = if static_segs.is_empty() {
            drive.to_owned()
        } else {
            format!("{drive}{}", static_segs.join(sep))
        };
        return (root, rel_pat);
    }

    let leading_sep = pattern.starts_with('/') || pattern.starts_with('\\');
    let sep = if pattern.contains('\\') { "\\" } else { "/" };
    let trimmed = pattern.trim_start_matches(['/', '\\']);
    let segs: Vec<&str> = trimmed.split(['/', '\\']).collect();
    let first_wild = segs
        .iter()
        .position(|s| s.contains('*') || s.contains('?'))
        .unwrap_or(segs.len());
    let static_segs = &segs[..first_wild];
    let rel_pat = segs[first_wild..].join("/");
    let root = if static_segs.is_empty() {
        if leading_sep {
            sep.to_owned()
        } else {
            ".".to_owned()
        }
    } else if leading_sep {
        format!("{sep}{}", static_segs.join(sep))
    } else if static_segs.len() == 1
        && is_windows_drive_prefix(static_segs[0])
        && trimmed
            .as_bytes()
            .get(2)
            .is_some_and(|b| matches!(b, b'/' | b'\\'))
    {
        format!("{}{sep}", static_segs[0])
    } else {
        static_segs.join(sep)
    };
    (root, rel_pat)
}

/// Segment-aware glob matcher supporting `*` (single segment wildcard), `?` (single char within
/// segment), and `**` (zero or more directory segments).
pub fn glob_matches(pattern: &str, candidate: &str) -> bool {
    let pat_segs: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    let cand_segs: Vec<&str> = candidate.split('/').filter(|s| !s.is_empty()).collect();
    let p_len = pat_segs.len();
    let c_len = cand_segs.len();

    // Bottom-up DP over segments to guarantee O(P * C) worst-case time.
    let mut dp = vec![vec![false; c_len + 1]; p_len + 1];
    dp[p_len][c_len] = true;
    for pi in (0..p_len).rev() {
        if pat_segs[pi] == "**" {
            dp[pi][c_len] = dp[pi + 1][c_len];
        }
        for ci in (0..c_len).rev() {
            if pat_segs[pi] == "**" {
                dp[pi][ci] = dp[pi + 1][ci] || dp[pi][ci + 1];
            } else if segment_matches(pat_segs[pi], cand_segs[ci]) {
                dp[pi][ci] = dp[pi + 1][ci + 1];
            }
        }
    }
    dp[0][0]
}

fn segment_matches(pat: &str, text: &str) -> bool {
    let p: Vec<char> = pat.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let mut pi = 0usize;
    let mut ti = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Expands one or more local paths, `file://` URIs, remote URIs, directories, or glob patterns
/// (`*`, `?`, `**`) into concrete [`ExpandedFile`]s in deterministic sorted order.
///
/// If `ext_filter` is `Some(predicate)`, only files matching `predicate` are kept when expanding
/// directories (explicitly named non-glob files are preserved).
pub fn expand_locations_with_roots<F>(
    locations: &[String],
    credentials: &StorageCredentials,
    ext_filter: Option<F>,
) -> exn::Result<Vec<ExpandedFile>, IoError>
where
    F: Fn(&str) -> bool,
{
    expand_with_listed_sizes(locations, credentials, ext_filter, None)
}

pub fn expand_with_listed_sizes<F>(
    locations: &[String],
    credentials: &StorageCredentials,
    ext_filter: Option<F>,
    mut listed_sizes: Option<&mut std::collections::HashMap<String, u64>>,
) -> exn::Result<Vec<ExpandedFile>, IoError>
where
    F: Fn(&str) -> bool,
{
    let mut out = Vec::new();
    let mut opendal_cache: Option<OpenDalObjectStore> = None;

    for loc in locations {
        let resolved;
        let loc = if !is_remote_uri(loc)
            && !crate::is_stdin_location(loc)
            && Path::new(loc).is_relative()
            && !loc.contains("://")
        {
            resolved = absolute_local_path(loc)?.to_string_lossy().into_owned();
            &resolved
        } else {
            loc
        };
        credentials.location_policy().check_read_path(loc)?;
        if is_remote_uri(loc) {
            if contains_glob(loc) {
                let (root, rel_pat) = split_glob_root(loc);
                let root = crate::canonicalize_remote_uri(&root)?;
                let store = match &opendal_cache {
                    Some(s) => s,
                    None => {
                        opendal_cache =
                            Some(OpenDalObjectStore::from_uri(&root, credentials.clone())?);
                        opendal_cache.as_ref().unwrap()
                    }
                };
                let recursive = rel_pat.contains("**") || rel_pat.contains('/');
                let store_c = store.clone();
                let root_c = root.clone();
                let entries =
                    crate::run_io(async move { store_c.list_entries(&root_c, recursive).await })?;
                let prefix = format!("{}/", root.trim_end_matches('/'));
                let mut matched = Vec::new();
                for entry in entries {
                    if entry.is_dir {
                        continue;
                    }
                    let Some(rel) = entry.uri.strip_prefix(&prefix) else {
                        continue;
                    };
                    if crate::dataset_layout::should_skip_relative_path_on_read(rel, false) {
                        continue;
                    }
                    if glob_matches(&rel_pat, rel) {
                        if let Some(sizes) = &mut listed_sizes
                            && entry.content_length > 0
                        {
                            sizes.insert(entry.uri.clone(), entry.content_length);
                        }
                        matched.push(ExpandedFile {
                            uri: entry.uri,
                            scan_root: Some(root.clone()),
                        });
                    }
                }
                if matched.is_empty() {
                    return Err(exn::Exn::new(IoError::table_not_found(format!(
                        "No files matched glob pattern '{}'",
                        redact_uri(loc)
                    ))));
                }
                matched.sort_by(|a, b| a.uri.cmp(&b.uri));
                out.extend(matched);
            } else {
                let path_part = loc.split(['?', '#']).next().unwrap_or(loc);
                let is_file_like = loc.contains('?') || is_supported_data_extension(path_part);
                if is_file_like {
                    out.push(ExpandedFile {
                        uri: loc.clone(),
                        scan_root: None,
                    });
                } else {
                    let store = match &opendal_cache {
                        Some(s) => s,
                        None => {
                            opendal_cache =
                                Some(OpenDalObjectStore::from_uri(loc, credentials.clone())?);
                            opendal_cache.as_ref().unwrap()
                        }
                    };
                    let store_c = store.clone();
                    let loc_c = loc.clone();
                    let entries =
                        crate::run_io(async move { store_c.list_entries(&loc_c, true).await })?;
                    let root = crate::canonicalize_remote_uri(loc)?;
                    let prefix = format!("{}/", root.trim_end_matches('/'));
                    let mut listed = Vec::new();
                    for entry in entries {
                        if entry.is_dir {
                            continue;
                        }
                        if let Some(rel) = entry.uri.strip_prefix(&prefix)
                            && crate::dataset_layout::should_skip_relative_path_on_read(rel, false)
                        {
                            continue;
                        }
                        let keep = match &ext_filter {
                            Some(pred) => pred(&entry.uri),
                            None => is_supported_data_extension(&entry.uri),
                        };
                        if keep {
                            if let Some(sizes) = &mut listed_sizes
                                && entry.content_length > 0
                            {
                                sizes.insert(entry.uri.clone(), entry.content_length);
                            }
                            listed.push(ExpandedFile {
                                uri: entry.uri,
                                scan_root: Some(root.clone()),
                            });
                        }
                    }
                    if listed.is_empty() {
                        out.push(ExpandedFile {
                            uri: loc.clone(),
                            scan_root: None,
                        });
                    } else {
                        listed.sort_by(|a, b| a.uri.cmp(&b.uri));
                        out.extend(listed);
                    }
                }
            }
        } else if contains_glob(loc) && (loc.contains('*') || !absolute_local_path(loc)?.exists()) {
            let (root_str, rel_pat) = split_glob_root(loc);
            let root_path = absolute_local_path(&root_str)?;
            std::fs::metadata(&root_path)
                .map_err(|error| crate::local_access_error(&root_path, error))?;
            let mut files = Vec::new();
            collect_local_glob_matches(
                &root_path,
                &root_path,
                &rel_pat,
                &credentials.location_policy().local,
                &mut files,
            )?;
            if files.is_empty() {
                return Err(exn::Exn::new(IoError::table_not_found(format!(
                    "No files matched glob pattern '{loc}'"
                ))));
            }
            files.sort();
            let norm_root = root_path.to_string_lossy().into_owned();
            for f in files {
                out.push(ExpandedFile {
                    uri: f.to_string_lossy().into_owned(),
                    scan_root: Some(norm_root.clone()),
                });
            }
        } else {
            let path = absolute_local_path(loc)?;
            if path.is_dir() {
                let mut files = Vec::new();
                collect_local_dir_files(
                    &path,
                    &ext_filter,
                    &credentials.location_policy().local,
                    &mut files,
                )?;
                files.sort();
                let norm_root = path.to_string_lossy().into_owned();
                for f in files {
                    out.push(ExpandedFile {
                        uri: f.to_string_lossy().into_owned(),
                        scan_root: Some(norm_root.clone()),
                    });
                }
            } else {
                out.push(ExpandedFile {
                    uri: path.to_string_lossy().into_owned(),
                    scan_root: None,
                });
            }
        }
    }

    for entry in &out {
        credentials.location_policy().check_read_path(&entry.uri)?;
    }
    Ok(out)
}

/// Resolves a local path against the coordinator context directory for worker handoff.
pub fn absolute_local_path(location: &str) -> exn::Result<PathBuf, IoError> {
    absolute_local_path_for_host(&crate::object_store::default_host(), location)
}

pub fn absolute_local_path_for_host(
    host: &goose_ir::GlobalContext,
    location: &str,
) -> exn::Result<PathBuf, IoError> {
    let path = local_path_from_location(location)?;
    Ok(host
        .absolute_path(&path)
        .map_err(|e| crate::local_access_error(&path, e))?)
}

fn collect_local_glob_matches(
    root: &Path,
    dir: &Path,
    rel_pat: &str,
    policy: &crate::LocalPathPolicy,
    out: &mut Vec<PathBuf>,
) -> exn::Result<(), IoError> {
    let entries = crate::local_io::read_dir(dir).map_err(|e| crate::local_access_error(dir, e))?;
    for entry in entries {
        let entry = entry.map_err(|e| crate::local_access_error(dir, e))?;
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| crate::local_access_error(&path, e))?;
        let name = entry.file_name();
        if crate::dataset_layout::should_skip_on_read(&name.to_string_lossy(), ft.is_dir()) {
            continue;
        }
        if ft.is_symlink() {
            policy.check_path(&path)?;
        }
        if ft.is_dir() {
            collect_local_glob_matches(root, &path, rel_pat, policy, out)?;
        } else if ft.is_file()
            && let Ok(rel) = path.strip_prefix(root)
        {
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            if glob_matches(rel_pat, &rel_str) {
                out.push(path);
            }
        }
    }
    Ok(())
}

fn collect_local_dir_files<F>(
    dir: &Path,
    ext_filter: &Option<F>,
    policy: &crate::LocalPathPolicy,
    out: &mut Vec<PathBuf>,
) -> exn::Result<(), IoError>
where
    F: Fn(&str) -> bool,
{
    let entries = crate::local_io::read_dir(dir).map_err(|e| crate::local_access_error(dir, e))?;
    for entry in entries {
        let entry = entry.map_err(|e| crate::local_access_error(dir, e))?;
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| crate::local_access_error(&path, e))?;
        let name = entry.file_name();
        if crate::dataset_layout::should_skip_on_read(&name.to_string_lossy(), ft.is_dir()) {
            continue;
        }
        if ft.is_symlink() {
            policy.check_path(&path)?;
        }
        if ft.is_dir() {
            collect_local_dir_files(&path, ext_filter, policy, out)?;
        } else if ft.is_file() {
            let s = path.to_string_lossy();
            let keep = match ext_filter {
                Some(pred) => pred(&s),
                None => is_supported_data_extension(&s),
            };
            if keep {
                out.push(path);
            }
        }
    }
    Ok(())
}

/// Full Hive path discovery result covering both virtual (path-only) columns and all path keys
/// (including keys that also appear physically in some or all files).
#[derive(Debug, Clone, Default)]
pub(crate) struct DiscoveredHiveLayout {
    pub(crate) virtual_hive: HivePartitionSpec,
    /// Ordered canonical names of all Hive partition keys discovered from directory segments
    /// (including keys present in `physical_schema`).
    pub(crate) all_path_keys: Vec<String>,
    /// Per-file ordered lowercased partition key sequence (for hierarchy consistency validation).
    pub(crate) per_file_key_order: Vec<Vec<String>>,
    /// Per-file flag indicating a duplicate partition key within that file's directory path.
    pub(crate) per_file_has_duplicate: Vec<bool>,
    /// Per-file lowercased partition key -> decoded raw value (`None` for SQL NULL) across all
    /// discovered path keys, used to backfill missing physical columns in mixed directories and
    /// check `InFileAndPath` value conflicts.
    pub(crate) raw_per_file: Vec<HashMap<String, Option<String>>>,
}

/// Discovers virtual Hive partition columns (`key=value` directory segments relative to each
/// file's `scan_root`, or common ancestor directory when multiple files share `key=value` dirs),
/// skipping any key that already exists case-insensitively in `physical_schema`.
pub fn discover_hive_partitions(
    files: &[ExpandedFile],
    physical_schema: &Schema,
) -> HivePartitionSpec {
    discover_hive_partitions_full(files, physical_schema).virtual_hive
}

pub(crate) fn discover_hive_partitions_full(
    files: &[ExpandedFile],
    physical_schema: &Schema,
) -> DiscoveredHiveLayout {
    discover_hive_partitions_with_overrides(
        files,
        physical_schema,
        &std::collections::BTreeMap::new(),
    )
    .expect("inferred Hive partition types never fail validation")
}

pub(crate) fn discover_hive_partitions_with_overrides(
    files: &[ExpandedFile],
    physical_schema: &Schema,
    column_types: &std::collections::BTreeMap<String, DataType>,
) -> exn::Result<DiscoveredHiveLayout, IoError> {
    if files.is_empty() {
        return Ok(DiscoveredHiveLayout::default());
    }

    let physical_names: BTreeSet<String> = physical_schema
        .fields
        .iter()
        .map(|f| f.name.to_ascii_lowercase())
        .collect();

    // Compute fallback common prefix when scan_root is absent across multiple files.
    let fallback_root = if files.len() > 1 && files.iter().all(|f| f.scan_root.is_none()) {
        common_dir_prefix(files)
    } else {
        None
    };

    let mut all_ordered_keys: Vec<String> = Vec::new();
    let mut all_key_canon_map: HashMap<String, String> = HashMap::new();
    let mut ordered_keys: Vec<String> = Vec::new();
    let mut key_canon_map: HashMap<String, String> = HashMap::new();
    let mut raw_per_file: Vec<HashMap<String, Option<String>>> = Vec::with_capacity(files.len());
    let mut raw_all_per_file: Vec<HashMap<String, Option<String>>> =
        Vec::with_capacity(files.len());
    let mut per_file_key_order: Vec<Vec<String>> = Vec::with_capacity(files.len());
    let mut per_file_has_duplicate: Vec<bool> = Vec::with_capacity(files.len());

    for file in files {
        let root_opt = file.scan_root.as_deref().or(fallback_root.as_deref());
        let rel_dirs = extract_relative_dir_segments(&file.uri, root_opt);
        let mut map = HashMap::new();
        let mut all_map = HashMap::new();
        let mut file_keys = Vec::new();
        let mut has_dup = false;
        let remote = is_remote_uri(&file.uri);
        for seg in rel_dirs {
            let Some((key_decoded, val_opt)) =
                crate::dataset_layout::parse_hive_segment(seg, remote)
            else {
                continue;
            };
            let lower = key_decoded.to_ascii_lowercase();
            if all_map.contains_key(&lower) {
                has_dup = true;
            }
            file_keys.push(lower.clone());
            all_key_canon_map.entry(lower.clone()).or_insert_with(|| {
                all_ordered_keys.push(key_decoded.clone());
                key_decoded.clone()
            });
            all_map.insert(lower.clone(), val_opt.clone());

            if physical_names.contains(&lower) {
                continue;
            }
            let canon_key = key_canon_map
                .entry(lower)
                .or_insert_with(|| {
                    ordered_keys.push(key_decoded.clone());
                    key_decoded
                })
                .clone();
            map.insert(canon_key, val_opt);
        }
        raw_per_file.push(map);
        raw_all_per_file.push(all_map);
        per_file_key_order.push(file_keys);
        per_file_has_duplicate.push(has_dup);
    }

    if ordered_keys.is_empty() {
        return Ok(DiscoveredHiveLayout {
            virtual_hive: HivePartitionSpec::default(),
            all_path_keys: all_ordered_keys,
            per_file_key_order,
            per_file_has_duplicate,
            raw_per_file: raw_all_per_file,
        });
    }

    // Infer consistent DataType per Hive key (Boolean -> Int64 -> Date32 -> TimestampMicros ->
    // Utf8), honoring any explicit `column_types` override so callers can keep string keys such
    // as leading-zero codes (`zip=02139`) or exact numeric/decimal types.
    let mut fields = Vec::with_capacity(ordered_keys.len());
    let mut col_types = Vec::with_capacity(ordered_keys.len());
    let mut col_overridden = Vec::with_capacity(ordered_keys.len());
    for key in &ordered_keys {
        let mut has_null = false;
        let mut non_null_vals: Vec<&str> = Vec::new();
        for file_map in &raw_per_file {
            match file_map.get(key) {
                Some(Some(v)) => non_null_vals.push(v.as_str()),
                _ => has_null = true,
            }
        }
        let explicit = column_types
            .get(key)
            .or_else(|| {
                column_types
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(key))
                    .map(|(_, dt)| dt)
            })
            .cloned();
        let is_overridden = explicit.is_some();
        let dt = explicit.unwrap_or_else(|| infer_hive_column_type(&non_null_vals));
        fields.push(Field::new(key.clone(), dt.clone(), has_null));
        col_types.push(dt);
        col_overridden.push(is_overridden);
    }

    let mut per_file_values = Vec::with_capacity(files.len());
    for (file, file_map) in files.iter().zip(raw_per_file.iter()) {
        let mut row = Vec::with_capacity(ordered_keys.len());
        for ((key, dt), &overridden) in ordered_keys
            .iter()
            .zip(col_types.iter())
            .zip(col_overridden.iter())
        {
            let sv = match file_map.get(key) {
                Some(Some(raw)) if overridden => {
                    let Some(parsed) = parse_typed_hive_value(raw, dt) else {
                        exn::bail!(IoError::invalid_sql(format!(
                            "Invalid Hive partition value {raw:?} for column '{key}' with overridden type {} in '{}'",
                            dt.sql_name(),
                            redact_uri(&file.uri),
                        )));
                    };
                    parsed
                }
                Some(Some(raw)) => parse_hive_scalar(raw, dt),
                _ => ScalarValue::Null(dt.clone()),
            };
            row.push(sv);
        }
        per_file_values.push(row);
    }

    Ok(DiscoveredHiveLayout {
        virtual_hive: HivePartitionSpec {
            fields,
            per_file_values,
        },
        all_path_keys: all_ordered_keys,
        per_file_key_order,
        per_file_has_duplicate,
        raw_per_file: raw_all_per_file,
    })
}

pub fn parse_hive_timestamp_micros(raw: &str) -> Option<i64> {
    let (date_part, time_part) = raw.split_once(' ').or_else(|| raw.split_once('T'))?;
    let days = parse_date32(date_part).ok()?;
    let (hms, frac_opt) = match time_part.split_once('.') {
        Some((hms, frac)) => (hms, Some(frac)),
        None => (time_part, None),
    };
    let mut parts = hms.split(':');
    let h_str = parts.next()?;
    let m_str = parts.next()?;
    let s_str = parts.next()?;
    if parts.next().is_some() || h_str.len() != 2 || m_str.len() != 2 || s_str.len() != 2 {
        return None;
    }
    let h: i64 = h_str.parse().ok()?;
    let m: i64 = m_str.parse().ok()?;
    let s: i64 = s_str.parse().ok()?;
    if !(0..24).contains(&h) || !(0..60).contains(&m) || !(0..60).contains(&s) {
        return None;
    }
    let micros_frac: i64 = match frac_opt {
        None => 0,
        Some(frac)
            if !frac.is_empty() && frac.len() <= 6 && frac.bytes().all(|b| b.is_ascii_digit()) =>
        {
            let mut scaled: i64 = frac.parse().ok()?;
            for _ in frac.len()..6 {
                scaled *= 10;
            }
            scaled
        }
        _ => return None,
    };
    let day_micros = i64::from(days).checked_mul(86_400_000_000)?;
    let sec_micros = (h * 3600 + m * 60 + s) * 1_000_000;
    day_micros.checked_add(sec_micros)?.checked_add(micros_frac)
}

/// Parses a non-null Hive partition path string strictly into `dt`, returning `None` when the
/// string cannot represent a valid value of `dt` (including `Null` and unsupported nested types).
pub(crate) fn parse_typed_hive_value(raw: &str, dt: &DataType) -> Option<ScalarValue> {
    let parsed = match dt {
        DataType::Null => return None,
        DataType::Boolean => {
            if raw.eq_ignore_ascii_case("true") {
                ScalarValue::Boolean(true)
            } else if raw.eq_ignore_ascii_case("false") {
                ScalarValue::Boolean(false)
            } else {
                return None;
            }
        }
        DataType::Int8 => ScalarValue::Int8(raw.parse::<i8>().ok()?),
        DataType::Int16 => ScalarValue::Int16(raw.parse::<i16>().ok()?),
        DataType::Int32 => ScalarValue::Int32(raw.parse::<i32>().ok()?),
        DataType::Int64 => ScalarValue::Int64(raw.parse::<i64>().ok()?),
        DataType::UInt8 => ScalarValue::UInt8(raw.parse::<u8>().ok()?),
        DataType::UInt16 => ScalarValue::UInt16(raw.parse::<u16>().ok()?),
        DataType::UInt32 => ScalarValue::UInt32(raw.parse::<u32>().ok()?),
        DataType::UInt64 => ScalarValue::UInt64(raw.parse::<u64>().ok()?),
        DataType::Float32 => {
            let v = raw.parse::<f32>().ok()?;
            if !v.is_finite() && raw.bytes().any(|b| b.is_ascii_digit()) {
                return None;
            }
            ScalarValue::Float32(v)
        }
        DataType::Float64 => {
            let v = raw.parse::<f64>().ok()?;
            if !v.is_finite() && raw.bytes().any(|b| b.is_ascii_digit()) {
                return None;
            }
            ScalarValue::Float64(v)
        }
        DataType::Decimal(p, s) => goose_ir::decimal::parse(raw, *p, *s).ok()?,
        DataType::Date32 => parse_date32(raw)
            .map(ScalarValue::Date32)
            .or_else(|_| raw.parse::<i32>().map(ScalarValue::Date32))
            .ok()?,
        DataType::TimestampMicros => parse_hive_timestamp_micros(raw)
            .or_else(|| raw.parse::<i64>().ok())
            .map(ScalarValue::TimestampMicros)?,
        DataType::Utf8 => ScalarValue::Utf8(raw.to_owned()),
        DataType::Binary => raw
            .strip_prefix(r"\x")
            .and_then(|hex| goose_ir::types::decode_hex(hex).ok())
            .map(ScalarValue::Binary)?,
        DataType::Variant => goose_ir::variant::parse_json(raw)
            .or_else(|_| goose_ir::variant::parse_json(&serde_json::json!(raw).to_string()))
            .map(ScalarValue::Variant)
            .ok()?,
        _ => return None,
    };
    (!parsed.is_null() && parsed.data_type() == *dt).then_some(parsed)
}

pub(crate) fn parse_hive_value_for_type(raw: Option<&str>, dt: &DataType) -> ScalarValue {
    raw.and_then(|text| parse_typed_hive_value(text, dt))
        .unwrap_or_else(|| ScalarValue::Null(dt.clone()))
}

/// The value a file's path gives to a column that is also part of the physical schema.
pub(crate) fn physical_hive_value(
    raw: Option<&str>,
    field: &Field,
    file_key: &str,
) -> exn::Result<ScalarValue, IoError> {
    let Some(text) = raw else {
        return Ok(ScalarValue::Null(field.data_type.clone()));
    };
    parse_typed_hive_value(text, &field.data_type).ok_or_else(|| {
        IoError::data_corruption(format!(
            "Partition value conflict in '{}': path value {text:?} is incompatible with column '{}' type {}",
            redact_uri(file_key),
            field.name,
            field.data_type.sql_name()
        ))
        .into()
    })
}

fn infer_hive_column_type(values: &[&str]) -> DataType {
    if values.is_empty() {
        return DataType::Utf8;
    }
    if values
        .iter()
        .all(|v| v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("false"))
    {
        return DataType::Boolean;
    }
    if values.iter().all(|v| is_clean_i64(v)) {
        return DataType::Int64;
    }
    if values.iter().all(|v| parse_date32(v).is_ok()) {
        return DataType::Date32;
    }
    if values
        .iter()
        .all(|v| parse_hive_timestamp_micros(v).is_some())
    {
        return DataType::TimestampMicros;
    }
    DataType::Utf8
}

fn is_clean_i64(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let bytes = s.as_bytes();
    let digits = if bytes[0] == b'-' { &bytes[1..] } else { bytes };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return false;
    }
    s.parse::<i64>().is_ok()
}

fn parse_hive_scalar(raw: &str, dt: &DataType) -> ScalarValue {
    match dt {
        DataType::Boolean => {
            if raw.eq_ignore_ascii_case("true") {
                ScalarValue::Boolean(true)
            } else if raw.eq_ignore_ascii_case("false") {
                ScalarValue::Boolean(false)
            } else {
                ScalarValue::Null(DataType::Boolean)
            }
        }
        DataType::Int64 => raw
            .parse::<i64>()
            .map(ScalarValue::Int64)
            .unwrap_or_else(|_| ScalarValue::Null(DataType::Int64)),
        DataType::Date32 => parse_date32(raw)
            .map(ScalarValue::Date32)
            .unwrap_or_else(|_| ScalarValue::Null(DataType::Date32)),
        DataType::TimestampMicros => parse_hive_timestamp_micros(raw)
            .map(ScalarValue::TimestampMicros)
            .unwrap_or_else(|| ScalarValue::Null(DataType::TimestampMicros)),
        _ => ScalarValue::Utf8(raw.to_owned()),
    }
}

fn strip_windows_root_prefix<'a>(uri: &'a str, root: &str) -> Option<&'a str> {
    if is_windows_drive_prefix(root) {
        let rest = uri.strip_prefix(root)?;
        return Some(rest.trim_start_matches(['/', '\\']));
    }
    let clean_root = root.trim_end_matches(['/', '\\']);
    if clean_root == "." {
        return Some(
            uri.strip_prefix("./")
                .or_else(|| uri.strip_prefix(r".\"))
                .unwrap_or(uri),
        );
    }
    if let Some(rest) = uri.strip_prefix(clean_root)
        && (rest.is_empty() || rest.starts_with(['/', '\\']))
    {
        return Some(rest.trim_start_matches(['/', '\\']));
    }
    // Fall back to separator-insensitive matching when Windows local paths mix `/` and `\`.
    let uri_bytes = uri.as_bytes();
    let root_bytes = clean_root.as_bytes();
    if uri_bytes.len() < root_bytes.len() {
        return None;
    }
    for (&u, &r) in uri_bytes.iter().zip(root_bytes.iter()) {
        let same = u == r || (matches!(u, b'/' | b'\\') && matches!(r, b'/' | b'\\'));
        if !same {
            return None;
        }
    }
    let rest = &uri[clean_root.len()..];
    if rest.is_empty() || rest.starts_with(['/', '\\']) {
        Some(rest.trim_start_matches(['/', '\\']))
    } else {
        None
    }
}

fn extract_relative_dir_segments<'a>(uri: &'a str, scan_root: Option<&str>) -> Vec<&'a str> {
    extract_relative_dir_segments_for(uri, scan_root, cfg!(windows))
}

pub(crate) fn extract_relative_dir_segments_for<'a>(
    uri: &'a str,
    scan_root: Option<&str>,
    windows_paths: bool,
) -> Vec<&'a str> {
    let remote = is_remote_uri(uri);
    let clean_uri = if remote {
        uri.split(['?', '#']).next().unwrap_or(uri)
    } else {
        uri
    };
    let Some(root) = scan_root else {
        return Vec::new();
    };
    let mut segs: Vec<&str> = if remote || !windows_paths {
        let clean_root = root.trim_end_matches('/');
        let rel = if clean_root == "." {
            clean_uri.trim_start_matches("./")
        } else if let Some(r) = clean_uri.strip_prefix(clean_root) {
            r.trim_start_matches('/')
        } else {
            return Vec::new();
        };
        rel.split('/').filter(|s| !s.is_empty()).collect()
    } else {
        let Some(rel) = strip_windows_root_prefix(clean_uri, root) else {
            return Vec::new();
        };
        rel.split(['/', '\\']).filter(|s| !s.is_empty()).collect()
    };
    // Exclude the filename itself.
    if !segs.is_empty() {
        segs.pop();
    }
    segs
}

fn common_dir_prefix(files: &[ExpandedFile]) -> Option<String> {
    common_dir_prefix_for(files, cfg!(windows))
}

fn common_dir_prefix_for(files: &[ExpandedFile], windows_paths: bool) -> Option<String> {
    fn split_parent(u: &str, windows_paths: bool) -> Vec<&str> {
        if is_remote_uri(u) {
            let clean = u.split(['?', '#']).next().unwrap_or(u);
            let mut parts: Vec<&str> = clean.split('/').collect();
            parts.pop();
            parts
        } else if windows_paths {
            let mut parts: Vec<&str> = u.split(['/', '\\']).collect();
            parts.pop();
            parts
        } else {
            let mut parts: Vec<&str> = u.split('/').collect();
            parts.pop();
            parts
        }
    }
    let mut prefix = split_parent(&files[0].uri, windows_paths);
    for f in &files[1..] {
        let cur = split_parent(&f.uri, windows_paths);
        let common_len = prefix
            .iter()
            .zip(cur.iter())
            .take_while(|(a, b)| a == b)
            .count();
        prefix.truncate(common_len);
    }
    // Strip trailing `key=value` segments from the common prefix so even if all files share one
    // partition directory they still expose it when passed as multiple explicit paths.
    while prefix.last().is_some_and(|s| s.contains('=')) {
        prefix.pop();
    }
    if prefix.is_empty() {
        None
    } else {
        let sep = if windows_paths && !is_remote_uri(&files[0].uri) && files[0].uri.contains('\\') {
            "\\"
        } else {
            "/"
        };
        Some(prefix.join(sep))
    }
}
