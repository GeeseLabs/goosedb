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

"""Shared/managed static compute pools configured with physical resources."""

from __future__ import annotations

import atexit
import hashlib
import os
import queue
import re
import secrets
import shutil
import subprocess
import tempfile
import time
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Protocol

from ._ffi import GooseError
from ._local_workers import LocalWorkers, node_args, stop
from ._remote import RemoteSession
from .compute import _flocks


@dataclass(frozen=True)
class NodeLimits:
    """Physical execution threads and memory limit per node."""

    threads: int | None = None
    memory_limit: str | None = None

    def __post_init__(self):
        if self.threads is not None and (type(self.threads) is not int or self.threads < 1):
            raise ValueError("Expected threads to be a positive integer")
        if self.memory_limit is not None and (
            not isinstance(self.memory_limit, str)
            or not re.fullmatch(r"[1-9][0-9]*(?:[KMGT]i?)?B?", self.memory_limit, re.I)
        ):
            raise ValueError("Expected memory_limit such as '4GiB' or '512MiB'")


@dataclass(frozen=True)
class FlockSpec:
    name: str
    threads: int | None
    memory_limit: str | None
    workers: int
    idle_secs: int
    profile: str | None = None


@dataclass(frozen=True)
class FlockStatus:
    name: str
    state: str
    coordinator_id: str | None
    workers: int
    threads: int | None
    memory_limit: str | None


class RunningFlock(Protocol):
    """One incarnation owned by the caller, with a query-only session."""

    coordinator_id: str
    reader: RemoteSession
    workers: int

    def is_running(self) -> bool: ...
    def close(self) -> None: ...


class FlockBackend(Protocol):
    """Resolve physical capacity and run a static Flock on a compute backend."""

    def profiles(self) -> dict[str, NodeLimits]: ...
    def resolve(self, *, profile: str | None, threads: int | None,
                memory_limit: str | None, workers: int) -> NodeLimits: ...
    def start(self, spec: FlockSpec) -> RunningFlock: ...


_GIB = 1 << 30
_PROFILES = (
    ("dev", 2, 2 * _GIB),
    ("small", 4, 8 * _GIB),
    ("medium", 8, 32 * _GIB),
    ("large", 16, 64 * _GIB),
)


def _format_bytes(n: int | None) -> str | None:
    if n is None:
        return None
    for suffix, shift in (("TiB", 40), ("GiB", 30), ("MiB", 20), ("KiB", 10), ("B", 0)):
        if n % (1 << shift) == 0:
            return f"{n >> shift}{suffix}"
    return f"{n}B"


def _parse_bytes(raw: str) -> int:
    text = raw.strip()
    match = re.fullmatch(r"([0-9]+)\s*([KMGT]?i?B?)?", text, re.I)
    if not match:
        raise ValueError(f"Expected memory_limit such as '4GiB' or '512MiB', got {raw!r}")
    amount = int(match.group(1))
    unit = (match.group(2) or "").lower()
    factors = {
        "": 1,
        "b": 1,
        "k": 1 << 10,
        "kb": 1000,
        "kib": 1 << 10,
        "m": 1 << 20,
        "mb": 1000**2,
        "mib": 1 << 20,
        "g": 1 << 30,
        "gb": 1000**3,
        "gib": 1 << 30,
        "t": 1 << 40,
        "tb": 1000**4,
        "tib": 1 << 40,
    }
    if unit not in factors:
        raise ValueError(f"Unknown memory_limit unit in {raw!r}")
    return amount * factors[unit]


def _host_cpu_count() -> int:
    if hasattr(os, "sched_getaffinity"):
        try:
            count = len(os.sched_getaffinity(0))
            if count > 0:
                return count
        except OSError:
            pass
    return max(os.cpu_count() or 1, 1)


def _cgroup_memory_limit_bytes() -> int | None:
    candidates = []
    # cgroup v2
    try:
        raw = Path("/sys/fs/cgroup/memory.max").read_text(encoding="ascii").strip()
        if raw.isdigit():
            val = int(raw)
            if 0 < val < (1 << 60):
                candidates.append(val)
    except OSError:
        pass
    # cgroup v1
    try:
        raw = Path("/sys/fs/cgroup/memory/memory.limit_in_bytes").read_text(encoding="ascii").strip()
        if raw.isdigit():
            val = int(raw)
            if 0 < val < (1 << 60):
                candidates.append(val)
    except OSError:
        pass
    return min(candidates) if candidates else None


def _host_memory_bytes() -> int | None:
    mem: int | None = None
    if os.name == "nt":
        try:
            import ctypes

            class _MemStatus(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            status = _MemStatus()
            status.dwLength = ctypes.sizeof(_MemStatus)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
                mem = int(status.ullTotalPhys)
        except Exception:
            mem = None
    else:
        try:
            for line in Path("/proc/meminfo").read_text(encoding="ascii").splitlines():
                if line.startswith("MemTotal:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        mem = int(parts[1]) * 1024
                    break
        except OSError:
            pass
        if mem is None and hasattr(os, "sysconf"):
            try:
                pages = os.sysconf("SC_PHYS_PAGES")
                page_size = os.sysconf("SC_PAGE_SIZE")
                if isinstance(pages, int) and isinstance(page_size, int) and pages > 0 and page_size > 0:
                    mem = pages * page_size
            except (OSError, ValueError):
                pass
        cgroup = _cgroup_memory_limit_bytes()
        if cgroup is not None:
            mem = cgroup if mem is None else min(mem, cgroup)
    return mem


def _max_local_nodes(threads: int, memory_bytes: int | None, cores: int, host_mem: int | None) -> int:
    cpu_cap = cores // threads
    if memory_bytes is not None and host_mem is not None:
        return min(cpu_cap, host_mem // memory_bytes)
    return cpu_cap


def _lookup_profile(name: str) -> tuple[str, int, int]:
    lower = name.lower()
    for profile_name, threads, memory_bytes in _PROFILES:
        if profile_name == lower:
            return profile_name, threads, memory_bytes
    raise ValueError(
        f"Unknown Flock profile {name!r}. Expected one of: dev, small, medium, large"
    )


class LocalFlockBackend:
    """Use host CPU/memory limits for local physical capacity checks and static process startup."""

    def __init__(self, *, binary=None, workspace=None, max_local_scan=None):
        executable = binary or os.environ.get("GOOSE_BIN") or shutil.which("goose")
        if not executable:
            raise GooseError("Set GOOSE_BIN or install the goose CLI to start a local Flock")
        self.binary = Path(executable).resolve(strict=True)
        self.workspace = Path(workspace).resolve(strict=True) if workspace is not None else None
        self.max_local_scan = max_local_scan

    def profiles(self) -> dict[str, NodeLimits]:
        cores = _host_cpu_count()
        host_mem = _host_memory_bytes()
        return {
            name: NodeLimits(threads, _format_bytes(memory_bytes))
            for name, threads, memory_bytes in _PROFILES
            if _max_local_nodes(threads, memory_bytes, cores, host_mem) > 0
        }

    def resolve(self, *, profile=None, threads=None, memory_limit=None, workers=0) -> NodeLimits:
        if self.max_local_scan is not None and workers == 0:
            raise ValueError("max_local_scan requires workers > 0")
        if profile is None and threads is None and memory_limit is None and not workers:
            return NodeLimits(None, None)
        preset = _lookup_profile(profile) if profile is not None else None
        if threads is not None and (type(threads) is not int or threads < 1):
            raise ValueError("thread count must be at least 1")
        explicit_memory: int | None = None
        if memory_limit is not None:
            explicit_memory = _parse_bytes(memory_limit)
            if explicit_memory == 0:
                raise ValueError("Expected --memory-limit to be greater than 0")

        cores = _host_cpu_count()
        host_mem = _host_memory_bytes()
        total_nodes = workers + 1
        resolved_threads = (
            threads
            if threads is not None
            else (preset[1] if preset is not None else max(cores // total_nodes, 1))
        )
        resolved_memory = explicit_memory if explicit_memory is not None else (preset[2] if preset is not None else None)
        capacity = _max_local_nodes(resolved_threads, resolved_memory, cores, host_mem)
        if total_nodes > capacity:
            mem_desc = f" and {_format_bytes(resolved_memory)}" if resolved_memory is not None else ""
            raise ValueError(
                f"Requested {total_nodes} local node(s) (1 coordinator + {workers} workers) "
                f"with {resolved_threads} thread(s){mem_desc} per node exceeds local capacity "
                f"({capacity} node(s) fit on this host). Lower threads, memory_limit, or workers."
            )
        return NodeLimits(resolved_threads, _format_bytes(resolved_memory))

    def start(self, spec: FlockSpec) -> RunningFlock:
        return _Pool(self, spec)


def _credentials(directory):
    reader, admin = secrets.token_hex(32), secrets.token_hex(32)
    config = directory / "server.toml"
    config.touch(mode=0o600)
    entries = []
    for role, token, scope in (("reader", reader, "query:read"), ("operator", admin, "cluster:admin")):
        digest = hashlib.sha256(token.encode()).hexdigest()
        entries.append(f'[[auth.tokens]]\nsubject="{role}"\ntenant="local"\nsha256="{digest}"\nscopes=["{scope}"]\n')
    config.write_text("".join(entries), encoding="utf-8")
    cluster = directory / "cluster"
    cluster.touch(mode=0o600)
    cluster.write_text(secrets.token_hex(32), encoding="ascii")
    return config, cluster, reader, admin


def _launch(stack, args, directory):
    env = {k: v for k, v in os.environ.items() if not k.startswith("GOOSE_")}
    reader = None
    proc = subprocess.Popen(args, cwd=directory, env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, errors="replace",
                            start_new_session=os.name != "nt")
    # Stop the process before joining the pipe reader, even if setup fails.
    stack.callback(proc.stderr.close)
    stack.callback(lambda: reader.join() if reader is not None and reader.ident is not None else None)
    stack.callback(stop, proc)
    ready = queue.Queue()

    def drain():
        for line in proc.stderr:
            match = re.fullmatch(r"Console & HTTP API\s*:\s*(http://127\.0\.0\.1:\d+)/", line.strip())
            if match:
                ready.put(match[1])
        ready.put(None)

    reader = Thread(target=drain, daemon=True)
    reader.start()
    try:
        url = ready.get(timeout=15)
    except queue.Empty:
        raise GooseError("Timed out starting the local coordinator") from None
    if not url:
        raise GooseError("Local coordinator exited during startup. Check the server workspace and options.")
    return proc, url


class _Pool:
    """One static coordinator incarnation with a fixed set of local workers."""

    def __init__(self, provider, spec: FlockSpec):
        self.stop = Event()
        self.error = None
        self._workers_lock = Lock()
        self._workers_count = 0
        self._local_workers = None
        with ExitStack() as resources:
            directory = Path(resources.enter_context(tempfile.TemporaryDirectory(prefix="goose-flock-")))
            config, cluster, token, admin = _credentials(directory)
            args = [provider.binary, "serve", "--config", config, "--cluster-token-file", cluster,
                    "--scratch-dir", directory / "scratch", "--http", "127.0.0.1:0"]
            if spec.idle_secs > 0:
                args.extend(["--idle-exit", str(spec.idle_secs)])
            limits = node_args(spec.threads, spec.memory_limit)
            if limits:
                args.extend(limits)
            if provider.workspace is not None:
                args.extend(["-w", provider.workspace])
            if provider.max_local_scan is not None:
                args.extend(["--max-local-scan", provider.max_local_scan])
            self.proc, url = _launch(resources, args, directory)
            workers = LocalWorkers(
                provider.binary,
                url,
                directory,
                cluster,
                quiet=True,
                threads=spec.threads,
                memory_limit=spec.memory_limit,
            )
            self._local_workers = workers
            resources.callback(workers.close)
            operator = resources.enter_context(RemoteSession(url, token=admin, timeout=3))
            self.reader = resources.enter_context(RemoteSession(url, token=token))
            workers.start(spec.workers)
            deadline = time.monotonic() + 15.0
            snapshot = operator._cluster_snapshot()
            while snapshot.get("metrics", {}).get("healthy_workers", 0) < spec.workers:
                workers.check_alive()
                if time.monotonic() >= deadline:
                    raise GooseError("Timed out waiting for local Flock workers to register")
                time.sleep(0.05)
                snapshot = operator._cluster_snapshot()
            self.coordinator_id = snapshot["coordinator_id"]
            self._workers_count = snapshot.get("metrics", {}).get("healthy_workers", 0)
            owner = resources.pop_all()
            try:
                self.monitor = Thread(target=self._monitor, args=(owner, workers),
                                      name=f"goose-{spec.name}", daemon=True)
                self.monitor.start()
            except BaseException:
                owner.close()
                raise
            atexit.register(self._atexit_cleanup)

    @property
    def workers(self):
        with self._workers_lock:
            return self._workers_count

    def _monitor(self, resources, workers):
        with resources:
            while not self.stop.wait(0.1) and self.proc.poll() is None:
                try:
                    workers.check_alive()
                except Exception as exc:
                    self.error = exc
                    return

    def is_running(self):
        if self.error:
            raise GooseError("Local Flock worker failed") from self.error
        return self.proc.poll() is None and self.monitor.is_alive()

    def _atexit_cleanup(self):
        try:
            self.close()
        except BaseException:
            self._force_stop()

    def _force_stop(self):
        if self._local_workers is not None:
            try:
                self._local_workers.close()
            except BaseException:
                pass
        try:
            stop(self.proc)
        except BaseException:
            pass

    def close(self):
        atexit.unregister(self._atexit_cleanup)
        self.stop.set()
        try:
            self.monitor.join()
        except BaseException:
            self._force_stop()
            raise


def _validate_options(name, workers, idle_secs):
    if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", name):
        raise ValueError("Expected a lowercase Flock name")
    if type(workers) is not int or workers < 0:
        raise ValueError("Expected non-negative workers")
    if type(idle_secs) is not int or idle_secs < 0:
        raise ValueError("Expected non-negative idle_secs")


class Flock:
    """Own one shared/managed static compute pool configured with physical resources."""

    def __init__(self, name: str | None = None, *, threads: int | None = None,
                 memory_limit: str | None = None, profile: str | None = None,
                 workers: int = 0, provider: FlockBackend | None = None,
                 idle_secs: int = 60):
        label = "anonymous-" + secrets.token_hex(8) if name is None else name
        _validate_options(label, workers, idle_secs)
        NodeLimits(threads, memory_limit)
        if profile is not None and (not isinstance(profile, str) or not profile.strip()):
            raise ValueError("Expected a non-empty profile name")
        provider = LocalFlockBackend() if provider is None else provider
        resolved = provider.resolve(
            profile=profile,
            threads=threads,
            memory_limit=memory_limit,
            workers=workers,
        )
        if not isinstance(resolved, NodeLimits):
            raise TypeError("FlockBackend.resolve must return NodeLimits")
        spec = FlockSpec(
            label,
            resolved.threads,
            resolved.memory_limit,
            workers,
            idle_secs,
            profile=profile,
        )
        self._configure(provider, spec, named=name is not None)

    def _configure(self, provider, spec: FlockSpec, *, named: bool):
        self.provider, self.spec = provider, spec
        self._named = named
        self._lock = Lock()
        self._binding = self._pool = None
        self._closed = False
        self._active = False

    @property
    def name(self):
        return self.spec.name

    def __enter__(self):
        with self._lock:
            if self._closed or self._active or (self._named and self.name in _flocks.get()):
                raise GooseError(f"Flock {self.name!r} is closed or already bound")
            if self._named:
                self._binding = _flocks.set({**_flocks.get(), self.name: self})
            self._active = True
        return self

    def __exit__(self, *args):
        if self._binding is not None:
            _flocks.reset(self._binding)
            self._binding = None
        self.close()

    def _release(self):
        pool, self._pool = self._pool, None
        if pool is not None:
            pool.close()

    def _current(self):
        if self._pool is not None:
            try:
                running = self._pool.is_running()
            except Exception:
                self._release()
                raise
            if not running:
                self._release()
        return self._pool

    def describe(self) -> FlockStatus:
        with self._lock:
            pool = self._current()
            state = "Running" if pool else "Closed" if self._closed else "Suspended"
            return FlockStatus(
                self.name,
                state,
                pool.coordinator_id if pool else None,
                pool.workers if pool else 0,
                self.spec.threads,
                self.spec.memory_limit,
            )

    status = describe

    def connect(self, *, read_only=False):
        """Open a borrowed session against this Flock."""
        from .compute import FlockSession

        return FlockSession(self, read_only=read_only)

    def acquire(self):
        with self._lock:
            if self._closed or not self._active:
                raise GooseError("Use Flock inside its context")
            if self._current() is None:
                self._pool = self.provider.start(self.spec)
            return self._pool.reader

    def attach(self, coordinator_id):
        with self._lock:
            pool = self._current()
            if not pool:
                raise GooseError("Original Flock coordinator is no longer running")
            if pool.coordinator_id != coordinator_id:
                raise GooseError(
                    f"HTTP 409: Original Flock coordinator is no longer running "
                    f"(expected {coordinator_id!r}, active {pool.coordinator_id!r}). "
                    "Re-run the query on the current coordinator."
                )
            return pool.reader

    def close(self):
        with self._lock:
            self._closed = True
            self._release()


class LocalFlock(Flock):
    """Local convenience constructor backed by LocalFlockBackend."""

    def __init__(self, name, *, threads=None, memory_limit=None, profile=None,
                 workers=0, workspace=None, binary=None,
                 idle_secs=60, max_local_scan=None):
        _validate_options(name, workers, idle_secs)
        provider = LocalFlockBackend(binary=binary, workspace=workspace, max_local_scan=max_local_scan)
        super().__init__(
            name,
            threads=threads,
            memory_limit=memory_limit,
            profile=profile,
            workers=workers,
            provider=provider,
            idle_secs=idle_secs,
        )
        self.workers = workers
        self.binary, self.workspace = provider.binary, provider.workspace
        self.idle_secs, self.max_local_scan = idle_secs, max_local_scan
