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

"""Resolve a named compute target after placement, independently of worker scaling."""

from __future__ import annotations

from contextlib import AbstractContextManager, ExitStack
from contextvars import ContextVar
import json
import os
from pathlib import Path
import re
import socket
import tempfile
from threading import Lock
from typing import Callable, Protocol, runtime_checkable
from urllib.parse import urlparse

from . import Session, _timeout_ms
from ._cursor import Cursor
from ._ffi import GooseError
from .dbapi import NotSupportedError
from ._params import prepare
from ._remote import RemoteSession, _validate_job_reference

# Only an explicit connect(flock=...) consults the caller's context. A Goosefile
# cannot discover these bindings, even when an alias happens to match.
_flocks = ContextVar("pygoose_flocks", default={})


def profiles(*, provider=None):
    """List recommended physical Flock profiles without starting compute."""
    if provider is None:
        from .flock import LocalFlockBackend
        provider = LocalFlockBackend()
    return provider.profiles()


@runtime_checkable
class ComputeProvider(Protocol):
    """Trusted client-side routing for one named compute target.

    The provider owns its resources. Each operation uses a child of the
    returned session so a workspace overlay cannot affect the next query.
    """

    def acquire(self) -> RemoteSession:
        """Find or start a coordinator for new work."""
        ...

    def attach(self, coordinator_id: str) -> RemoteSession:
        """Find the original coordinator without starting a replacement."""
        ...


class OnDemandCompute:
    """Own one lazy coordinator across client sessions until explicitly closed.

    The factory returns a context manager yielding a ready RemoteSession.
    Use a custom ComputeProvider for a fleet or cross-process discovery.
    """

    def __init__(self, start: Callable[[], AbstractContextManager[RemoteSession]]):
        self._start = start
        self._lock = Lock()
        self._resources = ExitStack()
        self._remote = None
        self._closed = False

    def __enter__(self) -> OnDemandCompute:
        with self._lock:
            self._check_open()
            return self

    def __exit__(self, *args) -> None:
        self.close()

    def _check_open(self):
        if self._closed:
            raise GooseError("Compute provider is closed")

    def acquire(self) -> RemoteSession:
        # Serialize cold starts across databases sharing this provider. Only
        # publish the session after the factory has finished successfully.
        with self._lock:
            self._check_open()
            if self._remote is None:
                with ExitStack() as resources:
                    remote = resources.enter_context(self._start())
                    if not isinstance(remote, RemoteSession):
                        raise TypeError("Compute factory must yield a RemoteSession")
                    self._resources = resources.pop_all()
                    self._remote = remote
            return self._remote

    def attach(self, coordinator_id: str) -> RemoteSession:
        with self._lock:
            self._check_open()
            if self._remote is None:
                raise GooseError("No running coordinator for this job")
            # The Jobs API validates the requested ID on this sole endpoint.
            return self._remote

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._remote = None
        self._resources.close()


def _connection(target, name, *, coordinator_id=None, read_only: bool = False) -> RemoteSession:
    if isinstance(target, str):
        return RemoteSession(target, read_only=read_only)
    if isinstance(target, RemoteSession):
        return target.session(read_only=read_only)
    if isinstance(target, ComputeProvider):
        remote = target.acquire() if coordinator_id is None else target.attach(coordinator_id)
        if not isinstance(remote, RemoteSession):
            raise TypeError("Compute provider must return a RemoteSession")
        return remote.session(read_only=read_only)
    raise GooseError(f"Configure compute {name!r} with a coordinator URL, RemoteSession or ComputeProvider")


_CLI_FLOCK_NAME = re.compile(r"^[a-z][a-z0-9_-]{0,62}$")


def _cli_flocks_root() -> Path:
    for env_key, suffix in (
        ("GOOSE_FLOCK_DIR", ()),
        ("XDG_STATE_HOME", ("goose", "flocks")),
        ("HOME", (".local", "state", "goose", "flocks")),
    ):
        value = os.environ.get(env_key, "").strip()
        if value:
            return Path(value).joinpath(*suffix)
    return Path(tempfile.gettempdir()) / "goose-flocks"


def _endpoint_reachable(endpoint: str) -> bool:
    parsed = urlparse(endpoint)
    host = parsed.hostname
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if not host:
        return False
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


def _read_cli_flock_record(name: str) -> dict | None:
    if not _CLI_FLOCK_NAME.match(name):
        return None
    state_path = _cli_flocks_root() / name / "state.json"
    try:
        record = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    endpoint = record.get("endpoint")
    token_file = record.get("reader_token_file")
    if not isinstance(endpoint, str) or not isinstance(token_file, str):
        return None
    if not _endpoint_reachable(endpoint):
        return None
    return record


class _ManagedCliFlock:
    """Attach to a running local Flock started by `goose flock up <name>`."""

    def __init__(self, name: str):
        self.name = name

    def _open(self, record: dict) -> RemoteSession:
        try:
            token = Path(record["reader_token_file"]).read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise GooseError(f"Cannot read token for local Flock {self.name!r}: {exc}") from exc
        return RemoteSession(record["endpoint"], token=token or None, read_only=True)

    def acquire(self) -> RemoteSession:
        record = _read_cli_flock_record(self.name)
        if record is None:
            raise GooseError(
                f"Local Flock {self.name!r} is not running. Start it with 'goose flock up {self.name} --node-size ...'."
            )
        return self._open(record)

    def attach(self, coordinator_id: str) -> RemoteSession:
        record = _read_cli_flock_record(self.name)
        if record is None:
            raise GooseError(f"Local Flock {self.name!r} is not running")
        active = record.get("coordinator_id")
        if active and active != coordinator_id:
            raise GooseError(
                f"HTTP 409: Flock {self.name!r} coordinator changed "
                f"(expected {coordinator_id!r}, active {active!r}). "
                "Re-run the query on the current coordinator."
            )
        return self._open(record)


class FlockSession(Session):
    """Route every statement to one trusted binding, including catalog-free SQL."""

    def __init__(self, flock, compute=None, *, read_only=False):
        if not isinstance(read_only, bool):
            raise TypeError("Expected read_only to be a bool")
        if isinstance(flock, str):
            if not flock.strip():
                raise ValueError("Expected a non-empty Flock name")
            bindings = _flocks.get() if compute is None else compute
            if flock in bindings:
                self.name, self._target = flock, bindings[flock]
            elif compute is None and _read_cli_flock_record(flock) is not None:
                self.name, self._target = flock, _ManagedCliFlock(flock)
            else:
                raise GooseError(f"No compute binding for Flock {flock!r}")
        else:
            from .flock import Flock

            if not isinstance(flock, Flock):
                raise ValueError("Expected a Flock or a non-empty Flock name")
            if compute is not None:
                raise ValueError("A Flock object already specifies its compute binding")
            self.name, self._target = flock.name, flock
        self._read_only = read_only or isinstance(self._target, _ManagedCliFlock)
        self._resources = ExitStack()
        self._closed = False
        self._last_job = None

    def __repr__(self) -> str:
        return f"FlockSession({self.name!r}, read_only={self._read_only!r})"

    @property
    def read_only(self) -> bool:
        return self._read_only

    @property
    def tenant_id(self):
        return None

    def apply_workspace(self, workspace):
        raise NotSupportedError("FlockSession uses the workspace configured on its Flock binding")

    def register(self, name, obj):
        raise NotSupportedError("FlockSession does not support local table registration")

    def _check_open(self):
        if self._closed:
            raise GooseError("Flock session is closed")

    def __enter__(self):
        self._check_open()
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        self._closed = True
        self._resources.close()

    def describe(self):
        self._check_open()
        from .flock import Flock

        if not isinstance(self._target, Flock):
            raise GooseError("This compute binding has no Flock description")
        return self._target.describe()

    def fork(self, *, read_only=False):
        self._check_open()
        if not isinstance(read_only, bool):
            raise TypeError("Expected read_only to be a bool")
        return FlockSession(self.name, {self.name: self._target}, read_only=self._read_only or read_only)

    session = fork

    def _submit(self, sql, params, mode, *, stream, limits=None, write_origin=None):
        self._check_open()
        if self._read_only and write_origin is not None:
            raise GooseError("Read-only Flock session does not allow write_origin")
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("Expected a SQL statement")
        sql, params = prepare(sql, params, remote=True)
        remote = _connection(self._target, self.name, read_only=self._read_only)
        self._last_job = remote._submit_prepared(
            sql,
            params,
            mode,
            stream=stream,
            limits=limits,
            write_origin=write_origin,
        )
        return self._last_job

    def submit(self, sql, params=None, *, stage_execution_mode=None, limits=None, write_origin=None):
        return self._submit(
            sql,
            params,
            stage_execution_mode,
            stream=False,
            limits=limits,
            write_origin=write_origin,
        )

    def sql(self, sql, params=None, *, stage_execution_mode=None, limits=None, write_origin=None, timeout=None):
        timeout_ms = _timeout_ms(timeout)
        if timeout_ms is not None:
            if limits is not None and not isinstance(limits, dict):
                raise TypeError("Expected limits to be a dict")
            limits = {**(limits or {}), "timeout_ms": timeout_ms}
        return self._submit(
            sql,
            params,
            stage_execution_mode,
            stream=True,
            limits=limits,
            write_origin=write_origin,
        ).result()

    def resume(self, job_id, *, coordinator_id):
        self._check_open()
        _validate_job_reference(job_id, coordinator_id)
        remote = _connection(
            self._target,
            self.name,
            coordinator_id=coordinator_id,
            read_only=self._read_only,
        )
        self._last_job = remote.resume(job_id, coordinator_id=coordinator_id)
        return self._last_job

    def cursor(self):
        return Cursor(self)

    def cancel(self):
        if self._last_job:
            self._last_job.cancel()

    def progress(self):
        return self._last_job.progress() if self._last_job else {"phase": "idle"}
