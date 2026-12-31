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

//! Shared initialization and exclusive lock acquisition for coordinator scratch subdirectories.

use std::fs::File;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use crate::ControlError;

/// Creates (or adopts) `<root>/<subdir>`, acquires an exclusive `.owner.lock`, enforces `0o700`
/// permissions on Unix even for pre-existing directories, and purges stale files from prior runs.
pub(crate) fn prepare_owned_scratch_dir(
    root: &Path,
    subdir: &str,
) -> exn::Result<(PathBuf, Arc<File>), ControlError> {
    if root.as_os_str().is_empty() {
        exn::bail!(ControlError::invalid_sql(
            "scratch directory must not be empty"
        ));
    }
    let path = std::path::absolute(root.join(subdir))
        .map_err(|e| ControlError::internal(format!("Cannot resolve scratch directory: {e}")))?;
    let io = |e: std::io::Error| {
        ControlError::internal(format!("Cannot initialize scratch {subdir}: {e}"))
    };
    if path.symlink_metadata().is_ok_and(|meta| !meta.is_dir()) {
        exn::bail!(ControlError::invalid_sql(format!(
            "Scratch {subdir} must be a directory"
        )));
    }
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&path).map_err(io)?;
    let lock = goose_lakehouse::sink::open_lock_file(&path.join(".owner.lock")).map_err(io)?;
    lock.try_lock().map_err(|e| {
        ControlError::internal(format!("Cannot acquire scratch {subdir} directory: {e}"))
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).map_err(io)?;
    }
    for entry in std::fs::read_dir(&path).map_err(io)? {
        let entry = entry.map_err(io)?;
        if entry.file_name() == ".owner.lock" {
            continue;
        }
        if entry.file_type().map_err(io)?.is_dir() {
            std::fs::remove_dir_all(entry.path()).map_err(io)?;
        } else {
            std::fs::remove_file(entry.path()).map_err(io)?;
        }
    }
    Ok((path, Arc::new(lock)))
}
