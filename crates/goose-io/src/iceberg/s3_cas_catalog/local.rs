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

use std::fs::OpenOptions;
use std::io::ErrorKind;
use std::path::Path;
use std::path::PathBuf;

use goose_iceberg_catalog::CatalogTablePointer;
use goose_iceberg_catalog::s3_cas::TableIdent;

use super::S3CasCatalogAdapter;
use super::store;
use crate::IoError;
use crate::dataset_layout::is_foreign_benign_sidecar;
use crate::dataset_layout::is_goose_lock_sidecar;
use crate::local_access_error;

pub(super) struct LocalEntryPaths {
    pub(super) pointer: PathBuf,
    pub(super) legacy_lock: PathBuf,
    pub(super) tombstone: PathBuf,
    /// The directory `discover` would find the table in.
    pub(super) table_dir: PathBuf,
}

#[derive(Default)]
pub(super) struct BuryReceipt {
    created: bool,
    needs_tombstone: bool,
}

impl S3CasCatalogAdapter {
    /// Where a local catalog keeps the files of `ident`, or `None` for a remote warehouse.
    pub(super) fn local_entry_paths(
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
    /// path canonicalization resolves them.
    pub(super) fn check_no_local_symlinks(&self, raw_location: &str) -> exn::Result<(), IoError> {
        if crate::is_remote_uri(raw_location) {
            return Ok(());
        }
        let warehouse_root = crate::local_path_from_location(self.warehouse.as_str())?;
        let raw_path = crate::local_path_from_location(raw_location)?;
        let mut cur = raw_path.as_path();
        loop {
            match cur.symlink_metadata() {
                Ok(meta) if meta.file_type().is_symlink() => {
                    exn::bail!(IoError::access_denied(
                        "Cannot PURGE a table location through a symbolic link"
                    ));
                }
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(local_access_error(cur, e).into()),
            }
            if cur == warehouse_root
                || std::fs::canonicalize(cur).ok().as_deref() == Some(warehouse_root.as_path())
            {
                return Ok(());
            }
            let Some(parent) = cur.parent() else {
                exn::bail!(IoError::access_denied(
                    "Table location must reside inside the mounted warehouse"
                ));
            };
            cur = parent;
        }
    }

    /// Marks `ident` as removed while its files stay on disk. This runs before the pointer goes
    /// away, so no reader sees the old files without a pointer or a marker.
    pub(super) fn bury(&self, ident: &TableIdent) -> exn::Result<BuryReceipt, IoError> {
        let Some(paths) = self.local_entry_paths(ident)? else {
            return Ok(BuryReceipt::default());
        };
        let Ok((_, pointer)) = self.inner.load_table_pointer(ident) else {
            return Ok(BuryReceipt::default());
        };
        let data_dir = match &pointer {
            CatalogTablePointer::Iceberg(table) => {
                crate::local_path_from_location(&table.metadata_location)
                    .ok()
                    .and_then(|path| Some(path.parent()?.parent()?.to_path_buf()))
            }
            CatalogTablePointer::Generic(table) => {
                crate::local_path_from_location(&table.location).ok()
            }
        };
        if !paths.table_dir.exists() && !data_dir.is_some_and(|dir| dir.exists()) {
            return Ok(BuryReceipt::default());
        }
        let created = self.create_tombstone(&paths.tombstone)?;
        Ok(BuryReceipt {
            created,
            needs_tombstone: true,
        })
    }

    fn create_tombstone(&self, tombstone: &Path) -> exn::Result<bool, IoError> {
        let key = crate::iceberg::metadata::path_to_file_uri(tombstone)?;
        self.credentials.location_policy().check_write_path(&key)?;
        if tombstone.is_symlink() {
            exn::bail!(IoError::access_denied("Invalid catalog tombstone"));
        }
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(tombstone)
        {
            Ok(_) => {
                crate::local_io::sync_parent_dir(tombstone)
                    .map_err(|e| local_access_error(tombstone, e))?;
                Ok(true)
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                if tombstone.is_symlink() {
                    exn::bail!(IoError::access_denied("Invalid catalog tombstone"));
                }
                Ok(false)
            }
            Err(e) => Err(local_access_error(tombstone, e).into()),
        }
    }

    /// Reverts a tombstone created by this call when the subsequent drop or rename failed and the
    /// pointer is still present on disk.
    pub(super) fn rollback_bury(&self, ident: &TableIdent, receipt: BuryReceipt) {
        if !receipt.created {
            return;
        }
        if let Ok(Some(paths)) = self.local_entry_paths(ident) {
            let _ = store::with_local_pointer_lock(&paths.pointer, |current_etag| {
                if current_etag.is_some() {
                    remove_marker(&paths.tombstone);
                }
                Ok(())
            });
        }
    }

    /// Ensures the tombstone stays present after a non-purge drop or rename deleted the pointer,
    /// serialized under the per-pointer lock so a delayed `unbury` from an earlier create cannot
    /// expose legacy data.
    pub(super) fn ensure_buried_if_removed(&self, ident: &TableIdent, receipt: BuryReceipt) {
        if !receipt.needs_tombstone {
            return;
        }
        if let Ok(Some(paths)) = self.local_entry_paths(ident) {
            let _ = store::with_local_pointer_lock(&paths.pointer, |current_etag| {
                if current_etag.is_none() {
                    let _ = self.create_tombstone(&paths.tombstone);
                }
                Ok(())
            });
        }
    }

    /// Drops the marker of a name that has a pointer again, serialized against pointer mutations
    /// and guarded by the created pointer's ETag so a concurrent drop's tombstone is never removed.
    pub(super) fn unbury_if_unchanged(&self, ident: &TableIdent, expected_etag: &str) {
        if let Ok(Some(paths)) = self.local_entry_paths(ident) {
            let _ = store::with_local_pointer_lock(&paths.pointer, |current_etag| {
                if current_etag == Some(expected_etag) {
                    remove_marker(&paths.tombstone);
                }
                Ok(())
            });
        }
    }

    /// Removes the marker and the pointer lock of a purged table. The marker stays while files
    /// of an older table could still be discovered under the name.
    pub(super) fn cleanup_purged_entry(&self, ident: &TableIdent) {
        if let Ok(Some(paths)) = self.local_entry_paths(ident) {
            let _ = store::with_local_pointer_lock(&paths.pointer, |current_etag| {
                if current_etag.is_none() && !paths.table_dir.join("metadata").exists() {
                    remove_marker(&paths.tombstone);
                }
                Ok(())
            });
            store::cleanup_local_pointer_lock(&paths.pointer);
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
pub(super) fn remove_table_leftovers(dir: &Path) {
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
