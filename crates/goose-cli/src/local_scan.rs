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
    "_temporary",
    "node_modules",
    "target",
    "__pycache__",
    ".venv",
    "venv",
];

/// Whether a directory belongs to a tool or an internal catalog (`_catalog`, `target`,
/// `node_modules`, etc.) rather than to the user's data.
pub(crate) fn is_tool_dir(dir: &Path) -> bool {
    dir.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| SKIPPED_DIR_NAMES.contains(&name))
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
    match crate::dataset::format_name(&path.to_string_lossy())? {
        "jsonl" => Some("ndjson"),
        name => Some(name),
    }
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

/// Bounded check for a local Apache Iceberg table directory (`metadata/version-hint.text` or
/// `metadata/*.metadata.json`). Verifies `metadata` is a real (non-symlink) directory and charges
/// every inspected entry against `visited` / `MAX_LOCAL_SCAN_ENTRIES`.
fn is_iceberg_table_dir_bounded(dir: &Path, visited: &mut usize, truncated: &mut bool) -> bool {
    let meta_dir = dir.join("metadata");
    let Ok(meta) = std::fs::symlink_metadata(&meta_dir) else {
        return false;
    };
    if !meta.file_type().is_dir() {
        return false;
    }
    let Ok(entries) = std::fs::read_dir(&meta_dir) else {
        return false;
    };
    for entry in entries.flatten() {
        if *visited >= MAX_LOCAL_SCAN_ENTRIES {
            *truncated = true;
            return false;
        }
        *visited += 1;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name == "version-hint.text" || name.ends_with(".metadata.json"))
        {
            return true;
        }
    }
    false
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
            // Pre-filter regular files by extension using `d_type` before any
            // expensive `canonicalize()` or `stat()` syscall. Symlinks and
            // directories still proceed to canonical containment checks below.
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if name_os.to_string_lossy().starts_with('.') || is_tool_dir(Path::new(&name_os)) {
                continue;
            }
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
                } else if is_iceberg_table_dir_bounded(&canon, visited, truncated) {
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

    if is_iceberg_table_dir_bounded(&canon_root, &mut visited, &mut truncated) {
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
