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

//! Local directory scanning for CLI directory inspection and interactive TUI exploration.

use std::path::Path;
use std::time::UNIX_EPOCH;

const MAX_LOCAL_SCAN_DEPTH: usize = 4;
const MAX_LOCAL_SCAN_FILES: usize = 500;
/// Hard cap on total directory entries inspected during a single local scan so
/// directories containing thousands of unrelated files return in milliseconds.
pub(crate) const MAX_LOCAL_SCAN_ENTRIES: usize = 4_096;
const SKIPPED_DIR_NAMES: &[&str] = &[
    ".git",
    ".hg",
    ".svn",
    "_catalog",
    "_gooseflow",
    "node_modules",
    "target",
    "__pycache__",
    ".venv",
    "venv",
];

/// Returns true when a directory entry is hidden (`.`-prefixed) or names an internal catalog,
/// workflow, or build directory (`_catalog`, `_gooseflow`, `target`, `node_modules`, etc.) that
/// local file discovery and directory inspection must skip.
pub(crate) fn should_skip_entry_name(name: &std::ffi::OsStr) -> bool {
    let name = name.to_string_lossy();
    name.starts_with('.') || SKIPPED_DIR_NAMES.contains(&name.as_ref())
}

/// A single local data file or table directory discovered under a local directory root.
#[derive(Debug, Clone)]
#[expect(dead_code, reason = "fields kept for local CLI metadata inspection")]
pub(crate) struct LocalDataFile {
    pub name: String,
    pub rel_path: String,
    pub path: String,
    pub kind: String,
    pub size_bytes: u64,
    pub modified_ms: Option<u64>,
}

/// Summary of local data files discovered under a directory root.
#[derive(Debug, Clone)]
#[expect(dead_code, reason = "fields kept for local CLI metadata inspection")]
pub(crate) struct LocalFilesResponse {
    pub root: Option<String>,
    pub root_name: Option<String>,
    pub files: Vec<LocalDataFile>,
    pub truncated: bool,
}

fn local_mtime_ms(meta: &std::fs::Metadata) -> Option<u64> {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .and_then(|d| u64::try_from(d.as_millis()).ok())
}

fn detect_data_file_kind(path: &Path) -> Option<&'static str> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    match ext.as_str() {
        "parquet" | "pq" => Some("parquet"),
        "csv" => Some("csv"),
        "tsv" => Some("tsv"),
        "json" => Some("json"),
        "ndjson" | "jsonl" => Some("ndjson"),
        "goose" => Some("goose"),
        _ => None,
    }
}

fn is_iceberg_table_dir(dir: &Path) -> bool {
    let meta_dir = dir.join("metadata");
    if !meta_dir.is_dir() {
        return false;
    }
    if meta_dir.join("version-hint.text").is_file() {
        return true;
    }
    let Ok(entries) = std::fs::read_dir(&meta_dir) else {
        return false;
    };
    for entry in entries.flatten().take(256) {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.ends_with(".metadata.json") {
            return true;
        }
    }
    false
}

fn dir_shallow_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for entry in entries.flatten().take(256) {
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            } else if meta.is_dir()
                && matches!(entry.file_name().to_str(), Some("data" | "metadata"))
                && let Ok(sub) = std::fs::read_dir(entry.path())
            {
                for child in sub.flatten().take(256) {
                    if let Ok(cm) = child.metadata()
                        && cm.is_file()
                    {
                        total = total.saturating_add(cm.len());
                    }
                }
            }
        }
    }
    total
}

/// Scans `root` for local analytical data files (`.parquet`, `.csv`, `.tsv`, `.json`, `.ndjson`,
/// `.jsonl`, `.goose`, and Iceberg table directories) while staying strictly inside `root`.
pub(crate) fn scan_local_data_files(root: &Path) -> LocalFilesResponse {
    let Ok(canon_root) = root.canonicalize() else {
        return LocalFilesResponse {
            root: Some(root.display().to_string()),
            root_name: root.file_name().map(|n| n.to_string_lossy().into_owned()),
            files: Vec::new(),
            truncated: false,
        };
    };
    let root_name = canon_root
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| canon_root.display().to_string());
    let mut files = Vec::new();
    let mut visited = 0usize;
    let mut truncated = false;

    fn walk(
        dir: &Path,
        canon_root: &Path,
        depth: usize,
        visited: &mut usize,
        out: &mut Vec<LocalDataFile>,
        truncated: &mut bool,
    ) {
        if depth > MAX_LOCAL_SCAN_DEPTH || *truncated {
            return;
        }
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        let mut dir_truncated = false;
        let mut candidates = Vec::new();
        for entry in entries.flatten() {
            if *visited >= MAX_LOCAL_SCAN_ENTRIES {
                dir_truncated = true;
                *truncated = true;
                break;
            }
            *visited += 1;
            let name_os = entry.file_name();
            if should_skip_entry_name(&name_os) {
                continue;
            }
            // Pre-filter regular files by extension using `d_type` before any
            // expensive `canonicalize()` or `stat()` syscall. Symlinks and
            // directories still proceed to canonical containment checks below.
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_file() && detect_data_file_kind(Path::new(&name_os)).is_none() {
                continue;
            }
            candidates.push((name_os, entry));
        }
        candidates.sort_by(|(a, _), (b, _)| a.cmp(b));
        for (name_os, entry) in candidates {
            if out.len() >= MAX_LOCAL_SCAN_FILES {
                *truncated = true;
                return;
            }
            let name = name_os.to_string_lossy();
            let raw_path = entry.path();
            let Ok(canon) = raw_path.canonicalize() else {
                continue;
            };
            if !canon.starts_with(canon_root) {
                continue;
            }
            let Ok(meta) = std::fs::metadata(&canon) else {
                continue;
            };
            let rel = canon
                .strip_prefix(canon_root)
                .unwrap_or(&canon)
                .to_string_lossy()
                .replace('\\', "/");
            if meta.is_dir() {
                if goose_io::goose_db::is_goose_location(&canon.to_string_lossy()) {
                    out.push(LocalDataFile {
                        name: name.into_owned(),
                        rel_path: rel,
                        path: canon.display().to_string(),
                        kind: "goose".into(),
                        size_bytes: dir_shallow_bytes(&canon),
                        modified_ms: local_mtime_ms(&meta),
                    });
                } else if is_iceberg_table_dir(&canon) {
                    out.push(LocalDataFile {
                        name: name.into_owned(),
                        rel_path: rel,
                        path: canon.display().to_string(),
                        kind: "iceberg".into(),
                        size_bytes: dir_shallow_bytes(&canon),
                        modified_ms: local_mtime_ms(&meta),
                    });
                } else if depth < MAX_LOCAL_SCAN_DEPTH && !dir_truncated && !*truncated {
                    walk(&canon, canon_root, depth + 1, visited, out, truncated);
                }
            } else if meta.is_file()
                && let Some(kind) = detect_data_file_kind(&canon)
            {
                out.push(LocalDataFile {
                    name: name.into_owned(),
                    rel_path: rel,
                    path: canon.display().to_string(),
                    kind: kind.into(),
                    size_bytes: meta.len(),
                    modified_ms: local_mtime_ms(&meta),
                });
            }
        }
    }

    if is_iceberg_table_dir(&canon_root) {
        if let Ok(meta) = std::fs::metadata(&canon_root) {
            files.push(LocalDataFile {
                name: root_name.clone(),
                rel_path: root_name.clone(),
                path: canon_root.display().to_string(),
                kind: "iceberg".into(),
                size_bytes: dir_shallow_bytes(&canon_root),
                modified_ms: local_mtime_ms(&meta),
            });
        }
    } else {
        walk(
            &canon_root,
            &canon_root,
            0,
            &mut visited,
            &mut files,
            &mut truncated,
        );
    }

    files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    LocalFilesResponse {
        root: Some(canon_root.display().to_string()),
        root_name: Some(root_name),
        files,
        truncated,
    }
}
