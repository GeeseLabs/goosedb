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

#[cfg(windows)]
use std::fs::File;
#[cfg(windows)]
use std::fs::OpenOptions;
use std::io;
#[cfg(windows)]
use std::os::windows::fs::OpenOptionsExt;
#[cfg(windows)]
use std::os::windows::io::AsRawHandle;
#[cfg(windows)]
use std::os::windows::io::RawHandle;
#[cfg(windows)]
use std::path::Path;

use goose_ir::hash::Xxh3_64;

/// Tagged Windows file identity separating native 128-bit IDs from 64-bit fallback indices.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowsFileId {
    /// Win32 `FILE_ID_INFO` (64-bit volume serial number + 128-bit file identifier).
    FileId128 { volume: u64, id: [u8; 16] },
    /// Legacy `BY_HANDLE_FILE_INFORMATION` (32-bit volume serial + 64-bit file index).
    FileIndex64 { volume: u32, index: u64 },
}

impl WindowsFileId {
    pub fn update_hash(&self, hash: &mut Xxh3_64) {
        match *self {
            Self::FileId128 { volume, id } => {
                hash.update(&[1]);
                hash.update(&volume.to_le_bytes());
                hash.update(&id);
            }
            Self::FileIndex64 { volume, index } => {
                hash.update(&[2]);
                hash.update(&volume.to_le_bytes());
                hash.update(&index.to_le_bytes());
            }
        }
    }
}

/// Win32 `FILE_ID_INFO` ABI layout (24 bytes, 8-byte aligned).
#[cfg(windows)]
#[repr(C)]
#[derive(Default)]
struct FileIdInfo {
    volume: u64,
    id: [u8; 16],
}

/// Win32 `BY_HANDLE_FILE_INFORMATION` ABI layout (52 bytes, 4-byte aligned).
#[cfg(windows)]
#[repr(C)]
#[derive(Default)]
struct ByHandleFileInformation {
    attributes: u32,
    creation_time: [u32; 2],
    last_access_time: [u32; 2],
    last_write_time: [u32; 2],
    volume: u32,
    size_high: u32,
    size_low: u32,
    links: u32,
    index_high: u32,
    index_low: u32,
}

// Check the layouts used by both Win32 calls without exporting the private FFI types.
#[cfg(windows)]
const _: () = {
    assert!(size_of::<FileIdInfo>() == 24);
    assert!(align_of::<FileIdInfo>() == 8);
    assert!(size_of::<ByHandleFileInformation>() == 52);
    assert!(align_of::<ByHandleFileInformation>() == 4);
};

#[cfg(windows)]
#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetFileInformationByHandleEx(
        file: RawHandle,
        class: i32,
        output: *mut FileIdInfo,
        size: u32,
    ) -> i32;
    fn GetFileInformationByHandle(file: RawHandle, output: *mut ByHandleFileInformation) -> i32;
}

/// Returns true only when `GetFileInformationByHandleEx(FileIdInfo)` failed because the
/// filesystem does not implement the `FileIdInfo` information class.
pub fn is_file_id_info_unsupported(err: &io::Error) -> bool {
    const ERROR_INVALID_FUNCTION: i32 = 1;
    const ERROR_NOT_SUPPORTED: i32 = 50;
    const ERROR_INVALID_PARAMETER: i32 = 87;
    const ERROR_CALL_NOT_IMPLEMENTED: i32 = 120;

    matches!(
        err.raw_os_error(),
        Some(
            ERROR_INVALID_FUNCTION
                | ERROR_NOT_SUPPORTED
                | ERROR_INVALID_PARAMETER
                | ERROR_CALL_NOT_IMPLEMENTED
        )
    )
}

pub fn fallback_identity_from_raw(
    volume: u32,
    index_high: u32,
    index_low: u32,
) -> io::Result<WindowsFileId> {
    let index = (u64::from(index_high) << 32) | u64::from(index_low);
    if volume == 0 && index == 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Windows file handle has no unique file identity",
        ));
    }
    Ok(WindowsFileId::FileIndex64 { volume, index })
}

/// Open a metadata-only handle (`dwDesiredAccess = 0`) that also works on directories and
/// read-restricted paths, matching `std::fs::metadata` semantics on Windows.
#[cfg(windows)]
pub fn open_metadata_handle(path: &Path) -> io::Result<File> {
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    OpenOptions::new()
        .access_mode(0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}

#[cfg(windows)]
pub(crate) fn file_handle_identity(file: &File) -> io::Result<WindowsFileId> {
    const FILE_ID_INFO: i32 = 18;
    let handle = file.as_raw_handle();
    let mut info128 = FileIdInfo::default();
    // SAFETY: The borrowed file keeps the handle open and info128 matches the FILE_ID_INFO layout.
    if unsafe {
        GetFileInformationByHandleEx(
            handle,
            FILE_ID_INFO,
            &mut info128,
            size_of::<FileIdInfo>() as u32,
        )
    } != 0
    {
        return Ok(WindowsFileId::FileId128 {
            volume: info128.volume,
            id: info128.id,
        });
    }

    let primary_err = io::Error::last_os_error();
    if !is_file_id_info_unsupported(&primary_err) {
        return Err(primary_err);
    }

    // Filesystems without FileIdInfo (e.g. FAT32/exFAT) may expose a legacy 64-bit file index.
    let mut info = ByHandleFileInformation::default();
    // SAFETY: The same live handle is used with writable BY_HANDLE_FILE_INFORMATION storage.
    if unsafe { GetFileInformationByHandle(handle, &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    fallback_identity_from_raw(info.volume, info.index_high, info.index_low)
}
