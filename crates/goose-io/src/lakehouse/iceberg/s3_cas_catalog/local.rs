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

//! Files a local warehouse keeps beside its pointers: tombstones of dropped or renamed tables,
//! and what a purge leaves behind.

use std::io::ErrorKind;
use std::path::Path;
use std::path::PathBuf;

use goose_iceberg_catalog::s3_cas::TableIdent;

use crate::IoError;
use crate::dataset_layout::is_foreign_benign_sidecar;
use crate::dataset_layout::is_goose_lock_sidecar;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::iceberg::s3_cas_catalog::store;
use crate::local_access_error;

pub(crate) struct LocalEntryPaths {
    pub(crate) pointer: PathBuf,
    pub(crate) legacy_lock: PathBuf,
    pub(crate) tombstone: PathBuf,
    /// The directory `discover` would find the table in.
    pub(crate) table_dir: PathBuf,
}

impl S3CasCatalogAdapter {
    /// Where a local catalog keeps the files of `ident`, or `None` for a remote warehouse.
    pub(crate) fn local_entry_paths(
        &self,
        ident: &TableIdent,
    ) -> exn::Result<Option<LocalEntryPaths>, IoError> {
        if self.warehouse.is_remote() {
            return Ok(None);
        }
        let relative = self.encoded_table_relative_path(ident)?;
        let (namespace, table) = relative
            .rsplit_once('/')
            .ok_or_else(|| IoError::invalid_sql("Missing namespace"))?;
        let root = crate::local_path_from_location(self.warehouse.as_str())?;
        let dir = root.join("_catalog").join("tables").join(namespace);
        Ok(Some(LocalEntryPaths {
            pointer: dir.join(format!("{table}.json")),
            legacy_lock: dir.join(format!(".{table}.json.lock")),
            tombstone: dir.join(format!(".{table}.tombstone")),
            table_dir: crate::local_path_from_location(&format!("{}/{relative}", self.warehouse))?,
        }))
    }

    /// Rejects any symlink on `raw_location` or its ancestors inside the local warehouse before
    /// destructive operations touch the resolved target. Paths outside the warehouse (including
    /// beneath symlinked OS prefixes such as `/var -> /private/var`) return `Ok(())` so
    /// `check_warehouse_child` preserves its `InvalidSql` contract.
    pub(crate) fn check_no_local_symlinks(&self, raw_location: &str) -> exn::Result<(), IoError> {
        if crate::is_remote_uri(raw_location) {
            return Ok(());
        }
        let warehouse_root = crate::local_path_from_location(self.warehouse.as_str())?;
        let raw_path = crate::local_path_from_location(raw_location)?;
        let mut cur = raw_path.as_path();
        let mut saw_symlink = false;
        loop {
            if cur == warehouse_root {
                if saw_symlink {
                    exn::bail!(IoError::access_denied(
                        "Cannot PURGE a table location through a symbolic link"
                    ));
                }
                return Ok(());
            }
            let cur_is_symlink = match cur.symlink_metadata() {
                Ok(meta) => meta.file_type().is_symlink(),
                Err(e) if e.kind() == ErrorKind::NotFound => false,
                Err(e) => return Err(local_access_error(cur, e).into()),
            };
            if cur_is_symlink {
                if std::fs::canonicalize(cur)
                    .ok()
                    .is_some_and(|resolved| resolved.starts_with(&warehouse_root))
                {
                    exn::bail!(IoError::access_denied(
                        "Cannot PURGE a table location through a symbolic link"
                    ));
                }
                saw_symlink = true;
            } else if std::fs::canonicalize(cur).ok().as_deref() == Some(warehouse_root.as_path()) {
                if saw_symlink {
                    exn::bail!(IoError::access_denied(
                        "Cannot PURGE a table location through a symbolic link"
                    ));
                }
                return Ok(());
            }
            let Some(parent) = cur.parent() else {
                return Ok(());
            };
            cur = parent;
        }
    }

    /// Drops the marker of a name that has a pointer again, serialized against pointer mutations
    /// and guarded by the created pointer's ETag so a concurrent drop's tombstone is never removed.
    pub(crate) fn unbury_if_unchanged(&self, ident: &TableIdent, expected_etag: &str) {
        if let Ok(Some(paths)) = self.local_entry_paths(ident) {
            let _ = store::with_local_pointer_lock(&self.io, &paths.pointer, |current_etag| {
                if current_etag == Some(expected_etag) {
                    remove_marker(&paths.tombstone);
                }
                Ok(())
            });
        }
    }

    /// Removes the marker and the pointer lock of a purged table. The marker stays while files
    /// of an older table could still be discovered under the name.
    pub(crate) fn cleanup_purged_entry(&self, ident: &TableIdent) {
        if let Ok(Some(paths)) = self.local_entry_paths(ident) {
            let _ = store::with_local_pointer_lock(&self.io, &paths.pointer, |current_etag| {
                if current_etag.is_none() && !paths.table_dir.join("metadata").exists() {
                    remove_marker(&paths.tombstone);
                }
                Ok(())
            });
            store::cleanup_local_pointer_lock(&self.io, &paths.pointer);
        }
    }
}

fn remove_marker(path: &Path) {
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        // A leftover marker is only read while the name has no pointer.
        log::warn!("Failed to remove a catalog tombstone: {error}");
    }
}

/// Removes the locks, staging files and empty directories a purge leaves in `dir`, then the locks
/// beside it. A file the table does not own stays, together with its parents.
pub(crate) fn remove_table_leftovers(dir: &Path) {
    let mut dirs = vec![(dir.to_path_buf(), false)];
    let mut next = 0;
    while let Some((current, internal)) = dirs.get(next).cloned() {
        next += 1;
        let Ok(entries) = std::fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            let internal = internal || (kind.is_dir() && name.starts_with(".goose-"));
            if kind.is_dir() {
                dirs.push((entry.path(), internal));
            } else if internal
                || is_goose_lock_sidecar(&name, false)
                || is_foreign_benign_sidecar(&name, false)
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
    for (path, _) in dirs.iter().rev() {
        // Fails on a directory that is not empty, which then stays.
        let _ = std::fs::remove_dir(path);
    }
    if let (Some(parent), Some(name)) = (dir.parent(), dir.file_name().and_then(|n| n.to_str())) {
        for candidate in [format!(".{name}.lock"), format!(".goose-lock-{name}")] {
            let candidate = parent.join(candidate);
            if !candidate.is_symlink() {
                let _ = std::fs::remove_file(candidate);
            }
        }
    }
}
