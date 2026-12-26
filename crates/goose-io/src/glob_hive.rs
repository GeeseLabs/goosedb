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
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;

pub(crate) const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Entries skipped during recursive dataset discovery, including staging paths.
pub fn hidden_entry(name: &str) -> bool {
    name.starts_with(['.', '_']) && name != HIVE_DEFAULT_PARTITION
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
        if self.fields.is_empty() || filters.is_empty() {
            return false;
        }
        let Some(vals) = self.per_file_values.get(file_idx) else {
            return false;
        };
        let mut stats: Vec<Option<ColumnStats>> = vec![None; full_schema.len()];
        for (h_idx, sv) in vals.iter().enumerate() {
            let col_idx = physical_col_count + h_idx;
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
        filters.iter().any(|expr| {
            hive_null_partition_prunes_expr(expr, full_schema, physical_col_count, vals)
        })
    }
}

fn hive_null_partition_prunes_expr(
    expr: &Expr,
    full_schema: &Schema,
    physical_col_count: usize,
    hive_vals: &[ScalarValue],
) -> bool {
    let is_null_hive_col = |mut e: &Expr| -> bool {
        while let Expr::Cast { expr, .. } = e {
            e = expr;
        }
        if let Expr::Column { name, .. } = e
            && let Some(idx) = full_schema.index_of(name)
            && idx >= physical_col_count
        {
            return hive_vals
                .get(idx - physical_col_count)
                .is_some_and(ScalarValue::is_null);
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

pub(crate) fn data_path(path: &str) -> &str {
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

/// Returns `true` when `path` ends with `.avro`.
pub fn is_avro_extension(path: &str) -> bool {
    let clean = data_path(path);
    clean
        .rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("avro"))
}

/// Returns `true` when `path` ends with `.parquet`, `.avro`, or a supported text dataset extension.
pub fn is_supported_data_extension(path: &str) -> bool {
    let clean = data_path(path);
    clean.rsplit_once('.').is_some_and(|(_, ext)| {
        ext.eq_ignore_ascii_case("parquet") || ext.eq_ignore_ascii_case("avro")
    }) || is_text_data_extension(clean)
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

pub(crate) fn expand_with_listed_sizes<F>(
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
                    if rel.split('/').any(hidden_entry) {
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
                            && rel.split('/').any(hidden_entry)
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
    let path = local_path_from_location(location)?;
    Ok(goose_ir::GlobalContext::current()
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
        let name = entry.file_name();
        if hidden_entry(&name.to_string_lossy()) {
            continue;
        }
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| crate::local_access_error(&path, e))?;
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
        let name = entry.file_name();
        if hidden_entry(&name.to_string_lossy()) {
            continue;
        }
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| crate::local_access_error(&path, e))?;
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

/// Discovers virtual Hive partition columns (`key=value` directory segments relative to each
/// file's `scan_root`, or common ancestor directory when multiple files share `key=value` dirs),
/// skipping any key that already exists case-insensitively in `physical_schema`.
pub fn discover_hive_partitions(
    files: &[ExpandedFile],
    physical_schema: &Schema,
) -> HivePartitionSpec {
    if files.is_empty() {
        return HivePartitionSpec::default();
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

    let mut ordered_keys: Vec<String> = Vec::new();
    let mut key_canon_map: HashMap<String, String> = HashMap::new();
    let mut raw_per_file: Vec<HashMap<String, Option<String>>> = Vec::with_capacity(files.len());

    for file in files {
        let root_opt = file.scan_root.as_deref().or(fallback_root.as_deref());
        let rel_dirs = extract_relative_dir_segments(&file.uri, root_opt);
        let mut map = HashMap::new();
        let remote = is_remote_uri(&file.uri);
        for seg in rel_dirs {
            // A listed object key already contains Hive escapes. Undo the URI
            // encoding on each segment before interpreting the key and value.
            // Keep the original file URI intact for reads and pruning.
            let decoded;
            let seg = if remote && seg.contains('%') {
                decoded = crate::percent::decode_lossy(seg);
                decoded.as_str()
            } else {
                seg
            };
            let Some((raw_k, raw_v)) = seg.split_once('=') else {
                continue;
            };
            let key_decoded = crate::percent::decode_lossy(raw_k);
            if key_decoded.is_empty() || hidden_entry(&key_decoded) {
                continue;
            }
            let lower = key_decoded.to_ascii_lowercase();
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

            let val_opt = if raw_v.is_empty() || raw_v == HIVE_DEFAULT_PARTITION {
                None
            } else {
                let decoded = crate::percent::decode_lossy(raw_v);
                if decoded.is_empty() {
                    None
                } else {
                    Some(decoded)
                }
            };
            map.insert(canon_key, val_opt);
        }
        raw_per_file.push(map);
    }

    if ordered_keys.is_empty() {
        return HivePartitionSpec::default();
    }

    // Infer consistent DataType per Hive key: Int64 -> Date32 -> Utf8.
    let mut fields = Vec::with_capacity(ordered_keys.len());
    let mut col_types = Vec::with_capacity(ordered_keys.len());
    for key in &ordered_keys {
        let mut has_null = false;
        let mut non_null_vals: Vec<&str> = Vec::new();
        for file_map in &raw_per_file {
            match file_map.get(key) {
                Some(Some(v)) => non_null_vals.push(v.as_str()),
                _ => has_null = true,
            }
        }
        let dt = infer_hive_column_type(&non_null_vals);
        fields.push(Field::new(key.clone(), dt.clone(), has_null));
        col_types.push(dt);
    }

    let mut per_file_values = Vec::with_capacity(files.len());
    for file_map in &raw_per_file {
        let mut row = Vec::with_capacity(ordered_keys.len());
        for (key, dt) in ordered_keys.iter().zip(col_types.iter()) {
            let sv = match file_map.get(key) {
                Some(Some(raw)) => parse_hive_scalar(raw, dt),
                _ => ScalarValue::Null(dt.clone()),
            };
            row.push(sv);
        }
        per_file_values.push(row);
    }

    HivePartitionSpec {
        fields,
        per_file_values,
    }
}

fn infer_hive_column_type(values: &[&str]) -> DataType {
    if values.is_empty() {
        return DataType::Utf8;
    }
    if values.iter().all(|v| is_clean_i64(v)) {
        return DataType::Int64;
    }
    if values.iter().all(|v| parse_date32(v).is_ok()) {
        return DataType::Date32;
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
    // Avoid parsing leading-zero strings like "01" or "007" as integers (e.g. month=01).
    if digits.len() > 1 && digits[0] == b'0' {
        return false;
    }
    s.parse::<i64>().is_ok()
}

fn parse_hive_scalar(raw: &str, dt: &DataType) -> ScalarValue {
    match dt {
        DataType::Int64 => raw
            .parse::<i64>()
            .map(ScalarValue::Int64)
            .unwrap_or_else(|_| ScalarValue::Null(DataType::Int64)),
        DataType::Date32 => parse_date32(raw)
            .map(ScalarValue::Date32)
            .unwrap_or_else(|_| ScalarValue::Null(DataType::Date32)),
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
