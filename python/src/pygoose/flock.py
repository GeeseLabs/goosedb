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

"""Shared/managed compute pools configured with physical resources and elasticity."""

from __future__ import annotations

import atexit
import hashlib
import http.client
import json
import os
import queue
import re
import secrets
import shutil
import subprocess
import tempfile
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Protocol

from ._ffi import GooseError
from ._local_workers import LocalWorkers, node_args, stop
from ._remote import RemoteSession, _HttpError
from .compute import _flocks
from .provisioning import WorkerController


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
    min_workers: int
    max_workers: int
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
    min_workers: int
    max_workers: int


class RunningFlock(Protocol):
    """One incarnation owned by the caller, with a query-only session."""

    coordinator_id: str
    reader: RemoteSession
    workers: int

    def is_running(self) -> bool: ...
    def close(self) -> None: ...


class Provisioner(Protocol):
    """Resolve physical capacity and run a Flock on a compute backend."""

    def profiles(self) -> dict[str, NodeLimits]: ...
    def resolve(self, *, profile: str | None, threads: int | None,
                memory_limit: str | None, min_workers: int, max_workers: int) -> NodeLimits: ...
    def start(self, spec: FlockSpec) -> RunningFlock: ...


def _format_bytes(n: int | None) -> str | None:
    if n is None:
        return None
    for suffix, shift in (("TiB", 40), ("GiB", 30), ("MiB", 20), ("KiB", 10), ("B", 0)):
        if n % (1 << shift) == 0:
            return f"{n >> shift}{suffix}"
    return f"{n}B"


class LocalProvisioner:
    """Use the matching CLI for local physical capacity checks and process startup."""

    def __init__(self, *, binary=None, workspace=None, max_local_scan=None):
        executable = binary or os.environ.get("GOOSE_BIN") or shutil.which("goose")
        if not executable:
            raise GooseError("Set GOOSE_BIN or install the goose CLI to start a local Flock")
        self.binary = Path(executable).resolve(strict=True)
        self.workspace = Path(workspace).resolve(strict=True) if workspace is not None else None
        self.max_local_scan = max_local_scan

    def _inspect(self, *args):
        result = subprocess.run([self.binary, "flock", "profiles", "--format", "json", *args],
                                capture_output=True, text=True, timeout=10)
        if result.returncode:
            raise ValueError(result.stderr.strip() or "Cannot resolve local Flock resources")
        return json.loads(result.stdout)

    def profiles(self) -> dict[str, NodeLimits]:
        rows = self._inspect()["profiles"]
        return {
            row["name"]: NodeLimits(row["threads"], row["memory_limit"])
            for row in rows
            if row.get("fits_locally", True)
        }

    def resolve(self, *, profile=None, threads=None, memory_limit=None, min_workers=0, max_workers=0) -> NodeLimits:
        if self.max_local_scan is not None and max_workers == 0:
            raise ValueError("max_local_scan requires max_workers > 0")
        args = []
        if profile is not None:
            args.extend(["--profile", profile])
        if threads is not None:
            args.extend(["--threads", str(threads)])
        if memory_limit is not None:
            args.extend(["--memory-limit", memory_limit])
        if min_workers:
            args.extend(["--min-workers", str(min_workers)])
        if max_workers:
            args.extend(["--max-workers", str(max_workers)])
        if not args:
            return NodeLimits(None, None)
        resolved = self._inspect(*args)["resolved"]
        return NodeLimits(resolved["threads"], _format_bytes(resolved["memory_bytes"]))

    def start(self, spec: FlockSpec) -> RunningFlock:
        return _Pool(self, spec)


def _credentials(directory):
    # The coordinator gets hashes. Only the operator sees the plan token.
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
    # Let the OS choose a free port. Continue draining stderr after readiness.
    env = {k: v for k, v in os.environ.items() if not k.startswith("GOOSE_")}
    proc = subprocess.Popen(args, cwd=directory, env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, errors="replace",
                            start_new_session=os.name != "nt")
    ready = queue.Queue()

    def drain():
        for line in proc.stderr:
            match = re.fullmatch(r"Console & HTTP API\s*:\s*(http://127\.0\.0\.1:\d+)/", line.strip())
            if match:
                ready.put(match[1])
        ready.put(None)

    reader = Thread(target=drain, daemon=True)
    stack.callback(proc.stderr.close)
    stack.callback(lambda: reader.join() if reader.ident is not None else None)
    stack.callback(stop, proc)
    reader.start()
    try:
        url = ready.get(timeout=15)
    except queue.Empty:
        raise GooseError("Timed out starting the local coordinator") from None
    if not url:
        raise GooseError("Local coordinator exited during startup. Check the server workspace and options.")
    return proc, url


class _Pool:
    """One coordinator incarnation. The monitor owns cleanup even during idle exit."""

    def __init__(self, provider, spec: FlockSpec):
        max_workers = spec.max_workers
        self.stop = Event()
        self.error = None
        self._workers_lock = Lock()
        self._workers_count = 0
        self._local_workers = None
        with ExitStack() as resources:
            directory = Path(resources.enter_context(tempfile.TemporaryDirectory(prefix="goose-flock-")))
            config, cluster, token, admin = _credentials(directory)
            args = [provider.binary, "serve", "--config", config, "--cluster-token-file", cluster,
                    "--scratch-dir", directory / "scratch",
                    "--http", "127.0.0.1:0", "--min-workers", str(spec.min_workers),
                    "--max-workers", str(max_workers)]
            if spec.idle_secs > 0:
                args.extend(["--idle-ttl-secs", str(spec.idle_secs), "--idle-exit", str(spec.idle_secs)])
            limits = node_args(spec.threads, spec.memory_limit)
            if limits:
                args.extend(["--no-prewarm", *limits])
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
            controller = WorkerController(operator, workers, max_workers=max_workers)
            initial = controller.reconcile()
            self.coordinator_id = initial.coordinator_id
            self._workers_count = sum(1 for w in initial.workers if w.state == "Healthy")
            owner = resources.pop_all()
            try:
                scaling = controller if max_workers else None
                self.monitor = Thread(target=self._monitor, args=(owner, scaling, workers),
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

    def _monitor(self, resources, controller, workers):
        with resources:
            while not self.stop.wait(0.1) and self.proc.poll() is None:
                if controller is None:
                    continue
                try:
                    plan = controller.reconcile()
                    healthy = sum(1 for w in plan.workers if w.state == "Healthy")
                    with self._workers_lock:
                        self._workers_count = healthy
                except (ConnectionError, TimeoutError, http.client.HTTPException):
                    # A missed poll says nothing about demand. Keep the pool and
                    # read a fresh plan unless the coordinator has exited.
                    continue
                except _HttpError as exc:
                    if exc.status == 409 and exc.code in ("conflict", "cas_conflict") and (
                        exc.reason is None or "inactive" in exc.reason.lower()
                    ):
                        # Coordinator entered drain/shutdown and stopped pool
                        # reconciliation; wait for the process to finish exiting.
                        continue
                    self.error = exc
                    return
                except Exception as exc:
                    self.error = exc
                    return

    def is_running(self):
        if self.error:
            raise GooseError("Local worker controller failed") from self.error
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


def _validate_options(name, min_workers, max_workers, idle_secs):
    if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", name):
        raise ValueError("Expected a lowercase Flock name")
    if (type(min_workers) is not int or min_workers < 0
            or type(max_workers) is not int or max_workers < 0
            or min_workers > max_workers):
        raise ValueError("Expected non-negative min_workers <= max_workers")
    if type(idle_secs) is not int or idle_secs < 0:
        raise ValueError("Expected non-negative idle_secs")


class Flock:
    """Own one shared/managed compute pool configured with physical resources and elasticity."""

    def __init__(self, name: str | None = None, *, threads: int | None = None,
                 memory_limit: str | None = None, profile: str | None = None,
                 min_workers: int = 0, max_workers: int = 0,
                 provider: Provisioner | None = None, idle_secs: int = 60):
        label = "anonymous-" + secrets.token_hex(8) if name is None else name
        _validate_options(label, min_workers, max_workers, idle_secs)
        NodeLimits(threads, memory_limit)
        if profile is not None and (not isinstance(profile, str) or not profile.strip()):
            raise ValueError("Expected a non-empty profile name")
        provider = LocalProvisioner() if provider is None else provider
        resolved = provider.resolve(
            profile=profile,
            threads=threads,
            memory_limit=memory_limit,
            min_workers=min_workers,
            max_workers=max_workers,
        )
        if not isinstance(resolved, NodeLimits):
            raise TypeError("Provisioner.resolve must return NodeLimits")
        spec = FlockSpec(
            label,
            resolved.threads,
            resolved.memory_limit,
            min_workers,
            max_workers,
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
                self.spec.min_workers,
                self.spec.max_workers,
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
    """Local convenience constructor backed by LocalProvisioner."""

    def __init__(self, name, *, threads=None, memory_limit=None, profile=None,
                 min_workers=0, max_workers=0, workspace=None, binary=None,
                 idle_secs=60, max_local_scan=None):
        provider = LocalProvisioner(binary=binary, workspace=workspace, max_local_scan=max_local_scan)
        super().__init__(
            name,
            threads=threads,
            memory_limit=memory_limit,
            profile=profile,
            min_workers=min_workers,
            max_workers=max_workers,
            provider=provider,
            idle_secs=idle_secs,
        )
        self.min_workers = min_workers
        self.max_workers = max_workers
        self.binary, self.workspace = provider.binary, provider.workspace
        self.idle_secs, self.max_local_scan = idle_secs, max_local_scan
