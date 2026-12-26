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

use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::Ordering;

use super::MAX_NOTEBOOK_BYTES;
use super::NotebookMetaDto;
use super::TEMP_SEQ;
use super::local_mtime_ms;
use super::probe_notebook_title;
use super::read_notebook_text;
use super::validate_notebook_name;
use crate::ControlError;

fn ensure_dir(dir: &Path, create: bool) -> exn::Result<bool, ControlError> {
    if !dir.exists() {
        if !create {
            return Ok(false);
        }
        std::fs::create_dir_all(dir).map_err(|e| {
            ControlError::internal(format!("Cannot create notebooks directory: {e}"))
        })?;
    }
    let meta = std::fs::symlink_metadata(dir)
        .map_err(|e| ControlError::internal(format!("Cannot inspect notebooks directory: {e}")))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        exn::bail!(ControlError::access_denied(
            "Notebooks directory must be a real directory, not a symlink"
        ));
    }
    Ok(true)
}

pub(super) fn list_notebooks(dir: &Path) -> exn::Result<Vec<NotebookMetaDto>, ControlError> {
    if !ensure_dir(dir, false)? {
        return Ok(Vec::new());
    }
    let mut items = Vec::new();
    for entry in std::fs::read_dir(dir)
        .map_err(|e| ControlError::internal(format!("Cannot read notebooks directory: {e}")))?
    {
        let entry = entry
            .map_err(|e| ControlError::internal(format!("Cannot read notebook entry: {e}")))?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if validate_notebook_name(&name).is_err() {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        if meta.len() > MAX_NOTEBOOK_BYTES as u64 {
            continue;
        }
        let updated_at_ms = local_mtime_ms(&meta).unwrap_or(0);
        let title = std::fs::File::open(&path)
            .ok()
            .and_then(probe_notebook_title);
        items.push(NotebookMetaDto {
            name,
            title,
            updated_at_ms,
            size_bytes: meta.len(),
        });
    }
    items.sort_by(|a, b| {
        b.updated_at_ms
            .cmp(&a.updated_at_ms)
            .then_with(|| a.name.cmp(&b.name))
    });
    Ok(items)
}

pub(super) fn read_notebook(
    dir: &Path,
    name: &str,
) -> exn::Result<(String, u64, u64), ControlError> {
    validate_notebook_name(name)?;
    if !ensure_dir(dir, false)? {
        exn::bail!(ControlError::table_not_found(format!(
            "Notebook '{name}' not found"
        )));
    }
    let path = dir.join(name);
    let meta = std::fs::symlink_metadata(&path)
        .map_err(|_| ControlError::table_not_found(format!("Notebook '{name}' not found")))?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        exn::bail!(ControlError::access_denied(
            "Refusing to access symlink or non-regular file in notebooks directory"
        ));
    }
    if meta.len() > MAX_NOTEBOOK_BYTES as u64 {
        exn::bail!(ControlError::invalid_sql(
            "Notebook file exceeds maximum supported size (4 MiB)"
        ));
    }
    let file = std::fs::File::open(&path)
        .map_err(|e| ControlError::internal(format!("Cannot read notebook '{name}': {e}")))?;
    let content = read_notebook_text(file, name)?;
    let updated_at_ms = local_mtime_ms(&meta).unwrap_or(0);
    let size = content.len() as u64;
    Ok((content, updated_at_ms, size))
}

pub(super) fn write_notebook_atomic(
    dir: &Path,
    name: &str,
    content: &str,
) -> exn::Result<(u64, u64), ControlError> {
    validate_notebook_name(name)?;
    if content.len() > MAX_NOTEBOOK_BYTES {
        exn::bail!(ControlError::invalid_sql(
            "Notebook content exceeds maximum size (4 MiB)"
        ));
    }
    ensure_dir(dir, true)?;
    let target = dir.join(name);
    if let Ok(meta) = std::fs::symlink_metadata(&target)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        exn::bail!(ControlError::access_denied(
            "Refusing to overwrite symlink or non-regular file in notebooks directory"
        ));
    }
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = dir.join(format!(".{name}.tmp.{}.{seq}", std::process::id()));
    let write_res = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        exn::bail!(ControlError::internal(format!(
            "Failed to write notebook temp file: {err}"
        )));
    }
    if let Err(err) = std::fs::rename(&tmp_path, &target) {
        let _ = std::fs::remove_file(&tmp_path);
        exn::bail!(ControlError::internal(format!(
            "Failed to atomically replace notebook '{name}': {err}"
        )));
    }
    let meta = std::fs::metadata(&target)
        .map_err(|e| ControlError::internal(format!("Failed to stat saved notebook: {e}")))?;
    let updated_at_ms = local_mtime_ms(&meta).unwrap_or(0);
    Ok((updated_at_ms, meta.len()))
}

pub(super) fn delete_notebook(dir: &Path, name: &str) -> exn::Result<(), ControlError> {
    validate_notebook_name(name)?;
    if !ensure_dir(dir, false)? {
        exn::bail!(ControlError::table_not_found(format!(
            "Notebook '{name}' not found"
        )));
    }
    let target = dir.join(name);
    let meta = std::fs::symlink_metadata(&target)
        .map_err(|_| ControlError::table_not_found(format!("Notebook '{name}' not found")))?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        exn::bail!(ControlError::access_denied(
            "Refusing to delete symlink or non-regular file in notebooks directory"
        ));
    }
    std::fs::remove_file(&target)
        .map_err(|e| ControlError::internal(format!("Failed to delete notebook '{name}': {e}")))?;
    Ok(())
}
