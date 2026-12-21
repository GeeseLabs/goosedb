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

use std::ffi::CString;
use std::fs::File;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::fd::FromRawFd;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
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

fn c_name(s: &str) -> exn::Result<CString, ControlError> {
    CString::new(s).map_err(|_| ControlError::invalid_sql("Invalid notebook filename").into())
}

fn open_notebooks_dir_fd(dir: &Path, create: bool) -> exn::Result<Option<OwnedFd>, ControlError> {
    if !dir.exists() {
        if !create {
            return Ok(None);
        }
        std::fs::create_dir_all(dir).map_err(|e| {
            ControlError::internal(format!("Cannot create notebooks directory: {e}"))
        })?;
    }
    let c_dir = CString::new(dir.as_os_str().as_bytes())
        .map_err(|_| ControlError::invalid_sql("Invalid notebooks directory path"))?;
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: `c_dir` is a valid NUL-terminated path and flags require an existing non-symlink
    // directory.
    let fd = unsafe { libc::open(c_dir.as_ptr(), flags) };
    if fd < 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ELOOP) || err.raw_os_error() == Some(libc::ENOTDIR) {
            exn::bail!(ControlError::access_denied(
                "Notebooks directory must be a real directory, not a symlink"
            ));
        }
        exn::bail!(ControlError::internal(format!(
            "Cannot open notebooks directory: {err}"
        )));
    }
    // SAFETY: `fd` is a freshly opened, valid file descriptor owned exclusively by us.
    Ok(Some(unsafe { OwnedFd::from_raw_fd(fd) }))
}

fn open_file_at(dir_fd: &OwnedFd, name: &str) -> exn::Result<File, ControlError> {
    let cname = c_name(name)?;
    let flags = libc::O_RDONLY | libc::O_NONBLOCK | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: `dir_fd` is a valid open directory fd and `cname` is a valid flat filename.
    let fd = unsafe { libc::openat(dir_fd.as_raw_fd(), cname.as_ptr(), flags) };
    if fd < 0 {
        let err = std::io::Error::last_os_error();
        return match err.raw_os_error() {
            Some(libc::ENOENT) => {
                Err(ControlError::table_not_found(format!("Notebook '{name}' not found")).into())
            }
            Some(libc::ELOOP) => Err(ControlError::access_denied(
                "Refusing to follow symlink in notebooks directory",
            )
            .into()),
            _ => {
                Err(ControlError::internal(format!("Cannot open notebook '{name}': {err}")).into())
            }
        };
    }
    // SAFETY: `fd` is a freshly opened, valid file descriptor owned exclusively by us.
    let file = unsafe { File::from_raw_fd(fd) };
    let meta = file
        .metadata()
        .map_err(|e| ControlError::internal(format!("Cannot inspect notebook '{name}': {e}")))?;
    if !meta.is_file() {
        exn::bail!(ControlError::access_denied(
            "Refusing to read non-regular file in notebooks directory"
        ));
    }
    Ok(file)
}

pub(super) fn list_notebooks(dir: &Path) -> exn::Result<Vec<NotebookMetaDto>, ControlError> {
    let Some(dir_fd) = open_notebooks_dir_fd(dir, false)? else {
        return Ok(Vec::new());
    };
    let mut items = Vec::new();
    let entries = std::fs::read_dir(dir)
        .map_err(|e| ControlError::internal(format!("Cannot read notebooks directory: {e}")))?;
    for entry in entries {
        let entry = entry
            .map_err(|e| ControlError::internal(format!("Cannot read notebook entry: {e}")))?;
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        if validate_notebook_name(name).is_err() {
            continue;
        }
        let Ok(mut file) = open_file_at(&dir_fd, name) else {
            continue;
        };
        let Ok(meta) = file.metadata() else {
            continue;
        };
        if meta.len() > MAX_NOTEBOOK_BYTES as u64 {
            continue;
        }
        let updated_at_ms = local_mtime_ms(&meta).unwrap_or(0);
        let title = probe_notebook_title(&mut file);
        items.push(NotebookMetaDto {
            name: name.to_owned(),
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
    let Some(dir_fd) = open_notebooks_dir_fd(dir, false)? else {
        exn::bail!(ControlError::table_not_found(format!(
            "Notebook '{name}' not found"
        )));
    };
    let mut file = open_file_at(&dir_fd, name)?;
    let meta = file
        .metadata()
        .map_err(|e| ControlError::internal(format!("Cannot inspect notebook '{name}': {e}")))?;
    if meta.len() > MAX_NOTEBOOK_BYTES as u64 {
        exn::bail!(ControlError::invalid_sql(
            "Notebook file exceeds maximum supported size (4 MiB)"
        ));
    }
    let content = read_notebook_text(&mut file, name)?;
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
    let dir_fd = open_notebooks_dir_fd(dir, true)?.expect("create=true returns Some");
    let c_target = c_name(name)?;

    // Reject replacing a pre-existing symlink target via `fstatat(..., AT_SYMLINK_NOFOLLOW)`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `dir_fd` is valid and `c_target` is NUL-terminated.
    if unsafe {
        libc::fstatat(
            dir_fd.as_raw_fd(),
            c_target.as_ptr(),
            &mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } == 0
        && (st.st_mode & libc::S_IFMT) != libc::S_IFREG
    {
        exn::bail!(ControlError::access_denied(
            "Refusing to overwrite symlink or non-regular file in notebooks directory"
        ));
    }

    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{name}.tmp.{}.{seq}", std::process::id());
    let c_tmp = c_name(&tmp_name)?;
    let flags = libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: `dir_fd` is valid and `c_tmp` is a unique flat sibling filename.
    let tmp_fd = unsafe { libc::openat(dir_fd.as_raw_fd(), c_tmp.as_ptr(), flags, 0o600) };
    if tmp_fd < 0 {
        let err = std::io::Error::last_os_error();
        exn::bail!(ControlError::internal(format!(
            "Failed to create notebook temp file: {err}"
        )));
    }
    // SAFETY: `tmp_fd` is a freshly created fd owned exclusively by us.
    let mut tmp_file = unsafe { File::from_raw_fd(tmp_fd) };
    let write_res = (|| -> std::io::Result<std::fs::Metadata> {
        tmp_file.write_all(content.as_bytes())?;
        tmp_file.sync_all()?;
        tmp_file.metadata()
    })();
    drop(tmp_file);
    let meta = match write_res {
        Ok(m) => m,
        Err(err) => {
            // SAFETY: `dir_fd` and `c_tmp` are valid.
            unsafe {
                libc::unlinkat(dir_fd.as_raw_fd(), c_tmp.as_ptr(), 0);
            }
            exn::bail!(ControlError::internal(format!(
                "Failed to write notebook temp file: {err}"
            )));
        }
    };
    // SAFETY: `dir_fd`, `c_tmp`, and `c_target` are valid; `renameat` atomically replaces
    // the directory entry inside the pinned directory fd without path-traversal TOCTOU.
    if unsafe {
        libc::renameat(
            dir_fd.as_raw_fd(),
            c_tmp.as_ptr(),
            dir_fd.as_raw_fd(),
            c_target.as_ptr(),
        )
    } != 0
    {
        let err = std::io::Error::last_os_error();
        unsafe {
            libc::unlinkat(dir_fd.as_raw_fd(), c_tmp.as_ptr(), 0);
        }
        exn::bail!(ControlError::internal(format!(
            "Failed to atomically replace notebook '{name}': {err}"
        )));
    }
    let updated_at_ms = local_mtime_ms(&meta).unwrap_or(0);
    Ok((updated_at_ms, meta.len()))
}

pub(super) fn delete_notebook(dir: &Path, name: &str) -> exn::Result<(), ControlError> {
    validate_notebook_name(name)?;
    let Some(dir_fd) = open_notebooks_dir_fd(dir, false)? else {
        exn::bail!(ControlError::table_not_found(format!(
            "Notebook '{name}' not found"
        )));
    };
    let c_target = c_name(name)?;
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `dir_fd` and `c_target` are valid.
    if unsafe {
        libc::fstatat(
            dir_fd.as_raw_fd(),
            c_target.as_ptr(),
            &mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ENOENT) {
            exn::bail!(ControlError::table_not_found(format!(
                "Notebook '{name}' not found"
            )));
        }
        exn::bail!(ControlError::internal(format!(
            "Cannot inspect notebook '{name}': {err}"
        )));
    }
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        exn::bail!(ControlError::access_denied(
            "Refusing to delete symlink or non-regular file in notebooks directory"
        ));
    }
    // SAFETY: `dir_fd` and `c_target` are valid; unlink operates on the pinned directory fd.
    if unsafe { libc::unlinkat(dir_fd.as_raw_fd(), c_target.as_ptr(), 0) } != 0 {
        let err = std::io::Error::last_os_error();
        exn::bail!(ControlError::internal(format!(
            "Failed to delete notebook '{name}': {err}"
        )));
    }
    Ok(())
}
