# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""OS page-cache eviction and full-path mincore==0 cold verification for P1/P4 profiles."""

from __future__ import annotations

import ctypes
import os
import subprocess
from pathlib import Path

_POSIX_FADV_DONTNEED = 4
_PROT_READ = 1
_MAP_PRIVATE = 2
_MAP_FAILED = ctypes.c_void_p(-1).value
_MINCORE_CHUNK_BYTES = 256 * 1024 * 1024  # 256 MiB aligned window (~64 KiB mincore vec)


def list_data_files(data_dir: Path, ext: str = "parquet") -> list[Path]:
    return sorted(p for p in data_dir.rglob(f"*.{ext}") if p.is_file())


def drop_os_caches() -> bool:
    """Flush dirty buffers and drop OS page/dentry/inode caches on Linux."""
    subprocess.run(["sync"], check=False)
    try:
        Path("/proc/sys/vm/drop_caches").write_text("3\n")
        return True
    except OSError:
        return False


def _file_resident_bytes(path: Path) -> int:
    """Return resident page-cache bytes for a single file via Linux `mincore(2)`."""
    size = path.stat().st_size
    if size == 0:
        return 0
    page_size = os.sysconf("SC_PAGE_SIZE")
    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    libc.mmap.argtypes = [
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_longlong,
    ]
    libc.mmap.restype = ctypes.c_void_p
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    libc.munmap.restype = ctypes.c_int
    libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_ubyte)]
    libc.mincore.restype = ctypes.c_int

    chunk_size = (_MINCORE_CHUNK_BYTES // page_size) * page_size
    resident_pages = 0
    with path.open("rb") as f:
        fd = f.fileno()
        try:
            os.posix_fadvise(fd, 0, size, _POSIX_FADV_DONTNEED)
        except (AttributeError, OSError):
            pass
        offset = 0
        while offset < size:
            length = min(chunk_size, size - offset)
            addr = libc.mmap(None, length, _PROT_READ, _MAP_PRIVATE, fd, offset)
            if addr is None or addr == _MAP_FAILED:
                err = ctypes.get_errno()
                raise OSError(err, f"mmap failed for {path} at offset {offset}")
            try:
                num_pages = (length + page_size - 1) // page_size
                raw = bytearray(num_pages)
                vec = (ctypes.c_ubyte * num_pages).from_buffer(raw)
                rc = libc.mincore(ctypes.c_void_p(addr), ctypes.c_size_t(length), vec)
                if rc != 0:
                    err = ctypes.get_errno()
                    raise OSError(err, f"mincore failed for {path} at offset {offset}")
                resident_pages += sum(1 for b in raw if b & 1)
            finally:
                libc.munmap(ctypes.c_void_p(addr), ctypes.c_size_t(length))
            offset += length
    return min(size, resident_pages * page_size)


def evict_and_verify_cold_by_path(
    files: list[Path],
    *,
    require_drop_caches: bool = True,
) -> dict[str, int]:
    """Drop OS caches and check every file keyed by its full resolved path (no basename collisions)."""
    dropped = drop_os_caches()
    if require_drop_caches and not dropped:
        raise RuntimeError(
            "Failed to write /proc/sys/vm/drop_caches; run P1/P4 cold benchmarks with root privileges."
        )
    per_file: dict[str, int] = {}
    for p in files:
        resolved = p.resolve()
        per_file[str(resolved)] = _file_resident_bytes(resolved)
    return per_file


def evict_and_verify_cold(files: list[Path], *, require_drop_caches: bool = True) -> int:
    """Return total remaining resident bytes across all files (verified per full path)."""
    return sum(evict_and_verify_cold_by_path(files, require_drop_caches=require_drop_caches).values())
