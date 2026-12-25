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

use std::collections::HashMap;
use std::fs::File;
use std::fs::{self};
use std::io::ErrorKind;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use aws_lc_rs::digest::SHA256;
use aws_lc_rs::digest::digest;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::VersionedObject;
use parking_lot::Mutex;

use super::s3_cas_catalog::io_to_anyhow;
use crate::LocalPathPolicy;
use crate::credentials::StorageCredentials;

/// Local catalog objects use immutable byte snapshots and serialized pointer updates.
pub struct LocalFsCasStore {
    root: PathBuf,
    catalog_uri: String,
    credentials: StorageCredentials,
    maintain_only: bool,
}

fn etag(bytes: &[u8]) -> String {
    use std::fmt::Write;
    digest(&SHA256, bytes)
        .as_ref()
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            write!(s, "{b:02x}").expect("writing to a string");
            s
        })
}
fn read(path: &Path) -> anyhow::Result<Option<VersionedObject>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(VersionedObject {
            etag: etag(&bytes),
            bytes,
        })),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
impl LocalFsCasStore {
    pub fn new(root: &str, credentials: StorageCredentials) -> exn::Result<Self, crate::IoError> {
        let root = LocalPathPolicy::resolve_path(&crate::local_path_from_location(root)?)?;
        let catalog_uri = format!(
            "{}/_catalog/",
            super::metadata::path_to_file_uri(&root)?.trim_end_matches('/')
        );
        Ok(Self {
            root,
            credentials,
            catalog_uri,
            maintain_only: false,
        })
    }

    pub(crate) fn new_for_maintain(
        root: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, crate::IoError> {
        let mut store = Self::new(root, credentials)?;
        store.maintain_only = true;
        Ok(store)
    }
    fn path(&self, key: &str) -> anyhow::Result<PathBuf> {
        self.credentials
            .location_policy()
            .check_read_path(key)
            .map_err(io_to_anyhow)?;
        // Catalog segments are already encoded by the catalog. Keep a literal
        // percent escape distinct from a path separator or a parent component.
        let path = if let Some(tail) = key.strip_prefix(&self.catalog_uri) {
            anyhow::ensure!(
                tail.split('/').all(|part| !matches!(part, "." | "..")) && !tail.starts_with('/'),
                "invalid catalog path"
            );
            self.root.join("_catalog").join(tail)
        } else {
            crate::local_path_from_location(key).map_err(io_to_anyhow)?
        };
        anyhow::ensure!(!path.is_symlink(), "invalid catalog symlink");
        let resolved = LocalPathPolicy::resolve_path(&path).map_err(io_to_anyhow)?;
        anyhow::ensure!(
            resolved.starts_with(&self.root) && resolved == path,
            "catalog path outside warehouse or through symbolic link"
        );
        Ok(resolved)
    }
    fn change(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: Option<&[u8]>,
    ) -> anyhow::Result<ConditionalWrite> {
        static SHARDS: [Mutex<()>; 256] = [const { Mutex::new(()) }; 256];
        let path = self.path(key)?;
        let policy = self.credentials.location_policy();
        if self.maintain_only {
            policy.check_maintain_path(key).map_err(io_to_anyhow)?;
        } else {
            policy.check_write_path(key).map_err(io_to_anyhow)?;
        }
        let parent = path
            .parent()
            .ok_or_else(|| anyhow::anyhow!("missing parent"))?;
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| anyhow::anyhow!("invalid filename"))?;
        let _guard = SHARDS
            [digest(&SHA256, path.as_os_str().as_encoded_bytes()).as_ref()[0] as usize]
            .lock();
        fs::create_dir_all(parent)?;
        let lock_path = parent.join(format!(".{name}.lock"));
        anyhow::ensure!(!lock_path.is_symlink(), "invalid catalog lock");
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        lock.lock()?;
        // Never unlink the lock. Other processes may be waiting on this inode.
        let current = read(&path)?;
        if (expected.is_some() || bytes.is_some())
            && current.as_ref().map(|o| o.etag.as_str()) != expected
        {
            return Ok(ConditionalWrite::PreconditionFailed);
        }
        let tag = if let Some(bytes) = bytes {
            let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
            tmp.write_all(bytes)?;
            tmp.as_file().sync_all()?;
            if expected.is_some() {
                tmp.persist(&path)?;
            } else if let Err(e) = tmp.persist_noclobber(&path) {
                if e.error.kind() == ErrorKind::AlreadyExists {
                    return Ok(ConditionalWrite::PreconditionFailed);
                }
                return Err(e.into());
            }
            etag(bytes)
        } else if let Some(obj) = current {
            fs::remove_file(&path)?;
            obj.etag
        } else {
            return Ok(ConditionalWrite::PreconditionFailed);
        };
        File::open(parent)?.sync_all()?;
        Ok(ConditionalWrite::Written { etag: tag })
    }
}
impl ObjectIO for LocalFsCasStore {
    fn validate_object_path(&self, key: &str) -> anyhow::Result<()> {
        self.path(key).map(|_| ())
    }
    fn get(&self, key: &str) -> anyhow::Result<Vec<u8>> {
        let path = self.path(key)?;
        fs::read(&path).with_context(|| format!("Failed to read {}", path.display()))
    }
    fn get_many(&self, paths: &[&str]) -> anyhow::Result<Vec<Vec<u8>>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        if paths.len() == 1 {
            return Ok(vec![self.get(paths[0])?]);
        }
        let mut unique: Vec<Vec<u8>> = Vec::new();
        let mut index_by_path: HashMap<&str, usize> = HashMap::with_capacity(paths.len());
        let mut order: Vec<usize> = Vec::with_capacity(paths.len());
        for &path in paths {
            if let Some(&idx) = index_by_path.get(path) {
                order.push(idx);
            } else {
                let bytes = self.get(path)?;
                let idx = unique.len();
                unique.push(bytes);
                index_by_path.insert(path, idx);
                order.push(idx);
            }
        }
        if unique.len() == paths.len() {
            return Ok(unique);
        }
        Ok(order.into_iter().map(|idx| unique[idx].clone()).collect())
    }
    fn put(&self, key: &str, bytes: &[u8]) -> anyhow::Result<()> {
        if matches!(
            self.put_if_not_exists(key, bytes)?,
            ConditionalWrite::PreconditionFailed
        ) {
            anyhow::ensure!(self.get(key)? == bytes, "immutable catalog object exists")
        }
        Ok(())
    }
}
impl CasObjectStore for LocalFsCasStore {
    fn exists(&self, key: &str) -> Result<bool, S3CasError> {
        let path = self.path(key).map_err(S3CasError::from)?;
        match fs::metadata(&path) {
            Ok(meta) => Ok(meta.is_file()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(S3CasError::Operation(e.to_string())),
        }
    }
    fn get_with_etag(&self, key: &str) -> anyhow::Result<Option<VersionedObject>> {
        read(&self.path(key)?)
    }
    fn put_if_not_exists(&self, key: &str, bytes: &[u8]) -> anyhow::Result<ConditionalWrite> {
        self.change(key, None, Some(bytes))
    }
    fn put_if_match(&self, key: &str, tag: &str, bytes: &[u8]) -> anyhow::Result<ConditionalWrite> {
        self.change(key, Some(tag), Some(bytes))
    }
    fn delete_if_match(&self, key: &str, tag: &str) -> anyhow::Result<ConditionalWrite> {
        self.change(key, Some(tag), None)
    }
    fn delete(&self, key: &str) -> anyhow::Result<()> {
        self.change(key, None, None)?;
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<String>> {
        let path = self.path(prefix)?;
        let mut pending = vec![if prefix.ends_with('/') || path.is_dir() {
            path
        } else {
            path.parent()
                .ok_or_else(|| anyhow::anyhow!("missing parent"))?
                .to_owned()
        }];
        let mut out = Vec::new();
        while let Some(dir) = pending.pop() {
            anyhow::ensure!(dir.starts_with(&self.root), "invalid catalog prefix");
            let entries = match fs::read_dir(dir) {
                Ok(e) => e,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for entry in entries {
                let entry = entry?;
                if entry.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    pending.push(entry.path())
                } else if kind.is_file() {
                    let key = if prefix.starts_with(&self.catalog_uri) {
                        let child = entry.path();
                        let suffix = child
                            .strip_prefix(self.root.join("_catalog"))?
                            .to_str()
                            .ok_or_else(|| anyhow::anyhow!("invalid catalog key"))?;
                        format!("{}{suffix}", self.catalog_uri)
                    } else if prefix.starts_with("file://") {
                        super::metadata::path_to_file_uri(&entry.path()).map_err(io_to_anyhow)?
                    } else {
                        entry.path().to_string_lossy().into_owned()
                    };
                    if key.starts_with(prefix) {
                        out.push(key)
                    }
                }
            }
        }
        out.sort();
        Ok(out)
    }
}
