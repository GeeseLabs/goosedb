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

"""Stateless Jobs API sessions using Python's standard HTTP stack."""
import copy
import html
import http.client
import io
import json
import os
import re
import ssl
import stat
import time
import uuid
from collections.abc import Mapping
from contextlib import closing, nullcontext
from pathlib import Path
from typing import Callable
from urllib.parse import urlsplit

from . import Session, _timeout_ms
from ._cursor import Cursor
from ._ffi import GooseError, error_fields
from ._ipc import Reader
from ._job import Job
from ._params import prepare
from ._workspace import serialize_workspace_mapping, workspace_source

# Bound the diagnostic JSON read from an HTTP peer. One extra byte detects truncation.
_MAX_ERROR_BODY_BYTES = 64 * 1024
# Job records can echo a 16 MiB request alongside status and schema metadata.
_MAX_RESPONSE_BYTES = 32 << 20
_ARROW = "application/vnd.apache.arrow.stream"
_DONE = {"SUCCEEDED", "FAILED", "CANCELLED"}
_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def workspace_spec(value):
    if value is None:
        return None
    if isinstance(value, Mapping):
        return json.loads(serialize_workspace_mapping(value))
    text, _ = workspace_source(value)
    if text.lstrip().startswith("{"):
        def unique(pairs):
            if len(dict(pairs)) != len(pairs):
                raise ValueError("Duplicate workspace field")
            return dict(pairs)
        return json.loads(text, object_pairs_hook=unique)
    if not text.strip():
        return {}
    # Keep YAML intact for the coordinator's strict decoder.
    first = next((line.strip() for line in text.splitlines()
                  if line.strip() and not line.strip().startswith("#")), "")
    if not first.startswith("[") and "=" not in first:
        return text
    try:
        import tomllib
    except ImportError:
        return text
    return tomllib.loads(text)


class _BoundedSource:
    """Enforce an explicit byte ceiling while streaming Arrow IPC into a local session."""

    def __init__(self, source, max_bytes):
        self._source = source
        self._max_bytes = max_bytes
        self.read_bytes = 0

    def read(self, n=-1):
        remaining = self._max_bytes - self.read_bytes
        chunk = self._source.read(remaining + 1 if n < 0 else min(n, remaining + 1))
        self.read_bytes += len(chunk)
        if self.read_bytes > self._max_bytes:
            self.close()
            raise GooseError(
                f"Retained result stream exceeded max_bytes={self._max_bytes}. "
                "Aggregate or add LIMIT on the coordinator first."
            )
        return chunk

    def close(self):
        self._source.close()


_JOB_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")


def _validate_job_reference(job_id, coordinator_id):
    if not isinstance(job_id, str) or not _JOB_ID.fullmatch(job_id):
        raise ValueError("Expected a valid job ID")
    if not isinstance(coordinator_id, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]+", coordinator_id):
        raise ValueError("Expected a coordinator ID")


def _job_record(data):
    """Decode a Jobs API record, rejecting bodies that would otherwise fail later as KeyError."""
    try:
        record = json.loads(data)
    except ValueError:
        record = None
    if (not isinstance(record, dict) or not isinstance(record.get("state"), str)
            or not isinstance(record.get("job_id"), str) or not _JOB_ID.fullmatch(record["job_id"])):
        raise GooseError("Invalid job record from the coordinator")
    return record


class _HttpError(GooseError):
    def __init__(self, status, detail):
        self.status = status
        nested = detail.get("error") if isinstance(detail, dict) and isinstance(detail.get("error"), dict) else None
        if nested is not None:
            fields = error_fields(nested)
            self.code = fields["code"]
            self.reason = nested.get("message")
            retryable = fields["retryable"] if fields["retryable"] is not None else status in (429, 502, 503, 504)
            fields["retryable"] = retryable
        else:
            fields = error_fields(detail) if isinstance(detail, dict) else {}
            self.code = fields.get("code")
            self.reason = detail.get("error") if isinstance(detail, dict) else None
            fields["retryable"] = status in (429, 502, 503, 504)
        message = f"Goose returned HTTP {status}"
        if isinstance(self.reason, str):
            if isinstance(self.code, str):
                message += f" [{self.code}]"
            message += ": " + self.reason
        super().__init__(message, **fields)


class _ResultBody:
    def __init__(self, response, connection, endpoint=None):
        self.response, self.connection, self.endpoint = response, connection, endpoint
        self.job_error = None

    def read(self, size):
        try:
            data = self.response.read(size)
            if len(data) == size or self.job_error is None:
                return data
        except TimeoutError:
            raise
        except (http.client.HTTPException, OSError) as exc:
            if self.job_error is None:
                target = f" at {self.endpoint}" if self.endpoint else ""
                raise GooseError(
                    f"Connection lost while reading from Goose coordinator{target}: {exc}",
                    code="transport",
                    category="transport",
                    retryable=True,
                ) from exc
        raise self.job_error()

    def close(self):
        try:
            self.response.close()
        finally:
            self.connection.close()


def _ipc_chunks(source):
    import pyarrow as pa
    from . import _frame_producer

    source = _frame_producer(source)
    if isinstance(source, pa.Table):
        reader = source.to_reader(max_chunksize=8192)
    elif isinstance(source, pa.RecordBatchReader):
        reader = source
    elif hasattr(source, "__arrow_c_stream__"):
        reader = pa.RecordBatchReader.from_stream(source)
    else:
        reader = pa.RecordBatchReader._import_from_c_capsule(source)
    # Flush each slice independently while retaining one IPC schema and end marker.
    buf = io.BytesIO()
    owner = nullcontext() if reader is source else closing(reader)
    with owner, pa.ipc.new_stream(buf, reader.schema) as writer:
        for batch in reader:
            offset = 0
            while offset < batch.num_rows:
                part = batch.slice(offset, 8192)
                while part.nbytes > 16 << 20 and part.num_rows > 1:
                    part = part.slice(0, part.num_rows // 2)
                writer.write_batch(part)
                offset += part.num_rows
                yield buf.getvalue()
                buf.seek(0)
                buf.truncate()
    yield buf.getvalue()


class RemoteSession(Session):
    def __init__(self, uri, *, token: str | Callable[[], str] | None = None, workspace=None, tenant_id=None, timeout=30,
                 tls_ca_file=None, ssl_context=None, read_only: bool = False):
        if not isinstance(read_only, bool):
            raise TypeError("Expected read_only to be a bool")
        endpoint = urlsplit(uri)
        if (endpoint.scheme not in ("http", "https") or not endpoint.hostname or endpoint.username is not None
                or endpoint.password is not None or endpoint.fragment or endpoint.query):
            raise ValueError("Expected an HTTP(S) coordinator URL")
        if tls_ca_file and ssl_context:
            raise ValueError("Specify one TLS trust configuration")
        self._endpoint, self._token, self.timeout = endpoint, token, timeout
        self._tenant_id = tenant_id
        self._read_only = read_only
        self._tls = ssl_context or (ssl.create_default_context(cafile=tls_ca_file) if endpoint.scheme == "https" else None)
        self._workspace = workspace_spec(workspace)
        self._coordinator = self._last_job = None
        self._uploads = {}
        self._closed = False

    @property
    def read_only(self) -> bool:
        return self._read_only

    def __repr__(self) -> str:
        endpoint = f"{self._endpoint.scheme}://{self._endpoint.netloc}{self._endpoint.path}"
        return f"RemoteSession({endpoint!r}, read_only={self._read_only!r}, tenant_id={self._tenant_id!r})"

    def _check_open(self):
        if self._closed:
            raise GooseError("Remote session is closed")

    def __enter__(self):
        self._check_open()
        return self

    def __exit__(self, *args):
        self.close()

    def register(self, name, source):
        """Stage a local file or Arrow producer for subsequent queries on this session."""
        self._check_open()
        if not isinstance(name, str) or len(name) > 64 or not _WORD.fullmatch(name):
            raise ValueError("Invalid input name")
        name = name.lower()

        def stage(fmt, chunks, length=None):
            return self._api_request("POST", "/uploads?format=" + fmt, json.loads,
                                     upload=chunks, length=length, coordinator=self._coordinator)

        if isinstance(source, (str, Path)):
            path = Path(source)
            fmt = path.suffix[1:].lower()
            if fmt not in ("parquet", "csv", "tsv", "json", "jsonl", "ndjson", "goose", "arrow"):
                raise ValueError("Unsupported upload extension")
            with path.open("rb") as file:
                info = os.fstat(file.fileno())
                length = info.st_size if stat.S_ISREG(info.st_mode) else None
                handle = stage(fmt, iter(lambda: file.read(65536), b""), length)
        else:
            with closing(_ipc_chunks(source)) as chunks:
                handle = stage("arrow", chunks)
        key = handle.get("upload_id")
        if not isinstance(key, str) or not _JOB_ID.fullmatch(key) or not key.startswith("upl_"):
            raise GooseError("Invalid upload handle")
        self.unregister(name)
        self._uploads[name] = "upload:" + key

    def unregister(self, name):
        ref = self._uploads.pop(name.lower(), None)
        if ref:
            try:
                self._api_request("DELETE", "/uploads/" + ref[7:], lambda _: None,
                                  coordinator=self._coordinator)
            except (GooseError, OSError, http.client.HTTPException):
                pass  # Expiry releases the object if cleanup cannot reach the coordinator.

    def close(self):
        for name in list(self._uploads):
            self.unregister(name)
        self._closed = True

    def fork(self, *, workspace=None, tenant_id=None, read_only: bool = False):
        self._check_open()
        if not isinstance(read_only, bool):
            raise TypeError("Expected read_only to be a bool")
        with_options = copy.copy(self)
        with_options._last_job = None
        with_options._uploads = {}
        with_options._workspace = copy.deepcopy(self._workspace) if workspace is None else workspace_spec(workspace)
        with_options._read_only = self._read_only or read_only
        if tenant_id is not None:
            with_options._tenant_id = tenant_id
        return with_options

    session = fork

    def apply_workspace(self, workspace):
        self._check_open()
        self._workspace = workspace_spec(workspace)

    def mount(self, name, kind, uri, **options):
        self._check_open()
        if not isinstance(name, str) or not _WORD.fullmatch(name):
            raise ValueError("Invalid mount name")
        if not isinstance(kind, str) or not _WORD.fullmatch(kind) or not isinstance(uri, str):
            raise ValueError("Invalid mount kind or URI")
        if self._workspace is None:
            self._workspace = {}
        if not isinstance(self._workspace, dict):
            raise ValueError("Use a workspace mapping for incremental catalog edits")
        kind_lower = kind.lower()
        field = "dataset" if kind_lower == "sample" else "endpoint" if kind_lower == "remote" else "uri"
        self._workspace.setdefault("catalogs", {})[name.lower()] = {
            **options, "type": kind_lower, field: uri.removeprefix("sample://") if field == "dataset" else uri,
        }

    def unmount(self, name):
        self._check_open()
        if not isinstance(name, str) or not _WORD.fullmatch(name):
            raise ValueError("Invalid mount name")
        if not isinstance(self._workspace, dict) or name.lower() not in self._workspace.get("catalogs", {}):
            raise ValueError(f"Unknown catalog {name!r}")
        del self._workspace["catalogs"][name.lower()]

    def _request(self, method, path, payload=None, *, arrow=False, coordinator=None, timeout=None):
        return self._api_request(method, "/jobs" + path, _job_record, payload,
                                 arrow=arrow, coordinator=coordinator, timeout=timeout)

    def _authorization(self):
        # A job can outlive its initial token. Resolve credentials before
        # each request, without replaying submissions on a 401.
        try:
            token = self._token() if callable(self._token) else self._token
        except Exception:
            raise GooseError("Could not obtain a coordinator token") from None
        if not isinstance(token, str) or not re.fullmatch(r"[!-~]+", token):
            raise GooseError("Expected a non-empty printable ASCII coordinator token without spaces")
        return "Bearer " + token

    def _api_request(self, method, path, decode, payload=None, *, arrow=False, coordinator=None, timeout=None, upload=None, length=None):
        ep = self._endpoint
        headers = {"Accept": _ARROW if arrow else "application/json"}
        if self._token is not None:
            headers["Authorization"] = self._authorization()
        limit = self.timeout if timeout is None else min(timeout, self.timeout) if self.timeout is not None else timeout
        if ep.scheme == "https":
            conn = http.client.HTTPSConnection(ep.hostname, ep.port, timeout=limit, context=self._tls)
        else:
            conn = http.client.HTTPConnection(ep.hostname, ep.port, timeout=limit)
        if coordinator or self._coordinator:
            headers["X-Goose-Coordinator-Id"] = coordinator or self._coordinator
        if self.tenant_id:
            headers["X-Goose-Tenant"] = self.tenant_id
        body = upload
        if upload is not None:
            if length is not None:
                headers["Content-Length"] = str(length)
            headers["Content-Type"] = _ARROW if path.endswith("=arrow") else "application/octet-stream"
        if payload is not None:
            body = json.dumps(payload, allow_nan=False).encode()
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, ep.path.rstrip("/") + "/api/v1" + path, body, headers)
            response = conn.getresponse()
            affinity = response.getheader("X-Goose-Coordinator-Id")
            # A replacement may serve durable records and results. Keep the
            # original coordinator pinned on the job, including for cancellation.
            job_read = (method == "GET" and response.status == 200
                        and re.fullmatch(r"/jobs/[A-Za-z0-9_-]{1,64}(?:/results)?", path.partition("?")[0]))
            if coordinator and affinity and affinity != coordinator and not job_read:
                response.close()
                raise GooseError("Coordinator changed during the request")
            if affinity:
                self._coordinator = affinity
            if not 200 <= response.status < 300:
                with response:
                    try:
                        body = response.read(_MAX_ERROR_BODY_BYTES + 1)
                        detail = json.loads(body) if len(body) <= _MAX_ERROR_BODY_BYTES else None
                    except (ValueError, http.client.IncompleteRead):
                        detail = None
                    raise _HttpError(response.status, detail)
            if arrow and response.status != 202:
                if response.getheader("Content-Type", "").split(";")[0] != _ARROW:
                    response.close()
                    raise GooseError("Expected an Arrow IPC result")
                source = _ResultBody(response, conn, f"{ep.scheme}://{ep.netloc}")
                conn = None
                return source
            with response:
                data = response.read(_MAX_RESPONSE_BYTES + 1)
                if len(data) > _MAX_RESPONSE_BYTES:
                    raise GooseError("Coordinator response exceeds the size limit")
                return decode(data)
        except TimeoutError:
            raise
        except (OSError, http.client.HTTPException) as exc:
            endpoint = f"{ep.scheme}://{ep.netloc}"
            retryable = not isinstance(exc, ssl.SSLCertVerificationError)
            raise GooseError(
                f"Failed to connect to Goose coordinator at {endpoint}: {exc}",
                code="transport",
                category="transport",
                retryable=retryable,
            ) from exc
        finally:
            if conn is not None:
                conn.close()

    def _cluster_snapshot(self):
        """Read the cluster snapshot from GET /api/v1/cluster. Requires cluster:admin."""
        if self._closed:
            raise GooseError("Remote session is closed")
        return self._api_request("GET", "/cluster", json.loads)

    def submit(self, sql, params=None, *, inputs: Mapping[str, str] | None = None, stage_execution_mode=None, limits=None, write_origin=None):
        return self._submit(
            sql,
            params,
            stage_execution_mode,
            stream=False,
            inputs=inputs,
            limits=limits,
            write_origin=write_origin,
        )

    def resume(self, job_id, *, coordinator_id):
        """Read the original job without resubmitting SQL or fetching rows."""
        if self._closed:
            raise GooseError("Remote session is closed")
        _validate_job_reference(job_id, coordinator_id)
        record = self._request("GET", f"/{job_id}", coordinator=coordinator_id)
        if record["job_id"] != job_id or record.get("coordinator_id") != coordinator_id:
            raise GooseError("Job reference does not match its coordinator")
        self._last_job = RemoteJob(self, record)
        return self._last_job

    def _submit(self, sql, params, stage_execution_mode, *, stream, inputs=None, limits=None, write_origin=None):
        if self._closed:
            raise GooseError("Remote session is closed")
        sql, params = prepare(sql, params, remote=True)
        return self._submit_prepared(
            sql,
            params,
            stage_execution_mode,
            stream=stream,
            inputs=inputs,
            limits=limits,
            write_origin=write_origin,
        )

    def _submit_prepared(
        self,
        sql,
        params,
        stage_execution_mode=None,
        *,
        stream,
        inputs=None,
        limits=None,
        write_origin=None,
    ):
        payload = {"sql": sql, "wait_ms": 0, "idempotency_key": str(uuid.uuid4())}
        caller_inputs = dict(inputs or {})
        caller_lower = {k.lower() for k in caller_inputs if isinstance(k, str)}
        inputs = {
            **{k: v for k, v in self._uploads.items() if k.lower() not in caller_lower},
            **caller_inputs,
        }
        if inputs:
            payload["inputs"] = inputs
        if stage_execution_mode is not None:
            payload["stage_execution_mode"] = stage_execution_mode
        if limits is not None:
            if not isinstance(limits, dict):
                raise TypeError("Expected limits to be a dict")
            payload["limits"] = dict(limits)
        if write_origin is not None:
            if self._read_only:
                raise GooseError("Read-only session does not allow write_origin")
            if not isinstance(write_origin, (str, dict)):
                raise TypeError("Expected write_origin to be a str or dict")
            payload["write_origin"] = write_origin
        if self._read_only:
            payload["read_only"] = True
        if params is not None:
            payload["params"] = params
        if self._workspace is not None:
            payload["workspace"] = self._workspace
        if stream:
            payload["result_mode"] = "stream_arrow"
        affinity = {"coordinator": self._coordinator} if inputs else {}
        try:
            record = self._request("POST", "", payload, **affinity)
        except _HttpError as exc:
            # The coordinator rejects an unstreamable statement before enqueuing a job.
            # Keep the exact legacy preflight messages for rolling upgrades against older servers.
            legacy_stream_rejection = (
                exc.status == 400
                and exc.code in ("invalid_sql", "invalid_request")
                and exc.reason in (
                    "Invalid result_mode",
                    "stream_arrow requires a single read-only statement",
                    "stream result_mode requires a single read-only statement",
                )
            )
            if not stream or (exc.code != "stream_unsupported" and not legacy_stream_rejection):
                raise
            del payload["result_mode"]
            record = self._request("POST", "", payload, **affinity)
        self._last_job = RemoteJob(self, record, stream="result_mode" in payload)
        return self._last_job

    def sql(self, sql, params=None, *, inputs: Mapping[str, str] | None = None, stage_execution_mode=None, limits=None, write_origin=None, timeout=None):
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
            inputs=inputs,
            limits=limits,
            write_origin=write_origin,
        ).result()

    def cursor(self):
        return Cursor(self)

    def cancel(self):
        if self._last_job:
            self._last_job.cancel()

    def progress(self):
        return self._last_job.progress() if self._last_job else {"phase": "idle"}


class RemoteJob(Job):
    def __init__(self, session, record, *, stream=False):
        self._stream = stream
        self._session, self._record = session, record
        self.job_id = record["job_id"]
        self._coordinator = record.get("coordinator_id") or session._coordinator

    def _request(self, method, suffix="", **kwargs):
        response = self._session._request(method, f"/{self.job_id}" + suffix,
                                          coordinator=self._coordinator, **kwargs)
        if isinstance(response, dict) and response["job_id"] != self.job_id:
            raise GooseError("Unexpected job ID from the coordinator")
        return response

    @property
    def reference(self):
        """Persist these two identifiers for resume(). No credentials or SQL."""
        return {"job_id": self.job_id, "coordinator_id": self._coordinator}

    def _materialized(self):
        if self._stream:
            raise GooseError("Use submit() to retain a result for later queries")
        self.wait()
        if self.state != "SUCCEEDED":
            raise self._failure()

    def preview(self, limit=10, *, offset=0):
        """Fetch only the requested page of a materialized result."""
        if any(type(n) is not int or not 0 <= n < 1 << 64 for n in (offset, limit)):
            raise ValueError("Expected nonnegative integer offset and limit")
        self._materialized()
        source = self._request("GET", f"/results?offset={offset}&limit={limit}", arrow=True)
        if isinstance(source, dict):
            raise GooseError("Unexpected response while opening a result page")
        return Reader(source, self._interrupt).result()

    def sql(self, sql, params=None, *, alias="prior"):
        """Query the retained result as a table on its original coordinator."""
        if not isinstance(alias, str) or not _WORD.fullmatch(alias):
            raise ValueError("Expected an SQL identifier as the result alias")
        self._materialized()
        remote = self._session.session()
        remote._coordinator = self._coordinator
        return remote._submit(sql, params, None, stream=True, inputs={alias: self.job_id}).result()

    def to_local(self, target, alias, *, max_bytes=64 << 20, max_rows=None):
        """Explicitly materialize a bounded retained result into an embedded Session."""
        if not isinstance(alias, str) or not _WORD.fullmatch(alias):
            raise ValueError("Expected an SQL identifier as the local table alias")
        if type(max_bytes) is not int or max_bytes < 1:
            raise ValueError("Expected a positive integer max_bytes")
        if max_rows is not None and (type(max_rows) is not int or max_rows < 0):
            raise ValueError("Expected a nonnegative integer max_rows")
        if getattr(target, "_lib", None) is None or not hasattr(target, "register"):
            raise TypeError("to_local requires an embedded Session")
        self._materialized()
        manifest = self._record.get("result") or {}
        rows = manifest.get("total_rows")
        if rows is None:
            rows = self._record.get("total_rows")
        nbytes = manifest.get("total_bytes")
        if max_rows is not None and rows is not None and rows > max_rows:
            raise GooseError(
                f"Retained result has {rows} rows, exceeding max_rows={max_rows}. "
                "Aggregate or add LIMIT on the coordinator first."
            )
        if nbytes is not None and nbytes > max_bytes:
            raise GooseError(
                f"Retained result is {nbytes} bytes, exceeding max_bytes={max_bytes}. "
                "Aggregate or add LIMIT on the coordinator first."
            )
        source = self._request("GET", "/results", arrow=True)
        if isinstance(source, dict):
            raise GooseError("Unexpected response while opening a retained result")
        bounded = _BoundedSource(source, max_bytes)
        result = Reader(bounded, self._interrupt).result()
        try:
            target.register(alias, result)
        finally:
            bounded.close()
        return {"alias": alias, "rows": rows, "bytes": nbytes if nbytes is not None else bounded.read_bytes}

    @property
    def state(self):
        return self._record["state"]

    @property
    def elapsed_ms(self):
        submitted = self._record.get("submitted_at_ms")
        finished = self._record.get("finished_at_ms")
        if submitted is None:
            return None
        end = finished if finished is not None else time.time_ns() // 1_000_000
        return max(0, end - submitted)

    @property
    def wall_ms(self):
        return self._record.get("wall_ms")

    @property
    def queue_ms(self):
        start = self._record.get("started_at_ms")
        submitted = self._record.get("submitted_at_ms")
        return None if start is None or submitted is None else max(0, start - submitted)

    @property
    def routing_mode(self):
        return self._record.get("routing_mode")

    @property
    def routing_reason(self):
        return self._record.get("progress", {}).get("routing_reason")

    @property
    def needed_workers(self):
        return self._record.get("needed_workers")

    @property
    def pool_wait_ms(self):
        return self._record.get("progress", {}).get("pool_wait_ms")

    @property
    def bytes_scanned(self):
        return max(self._record.get("bytes_scanned", 0),
                   self._record.get("progress", {}).get("bytes_scanned", 0))

    @property
    def profile(self):
        return self._record.get("profile")

    @property
    def stage_execution_mode(self):
        return self._record.get("stage_execution_mode")

    def _repr_html_(self):
        fields = (("Job", self.job_id), ("State", self.state), ("Mode", self.stage_execution_mode),
                  ("Elapsed (ms)", self.elapsed_ms), ("Queue (ms)", self.queue_ms),
                  ("Route", self.routing_mode), ("Reason", self.routing_reason),
                  ("Workers", self.needed_workers), ("Pool wait (ms)", self.pool_wait_ms),
                  ("Wall time (ms)", self.wall_ms if self.state in _DONE else None),
                  ("Scanned (bytes)", self.bytes_scanned))
        return "<table>" + "".join(
            f"<tr><th>{key}</th><td>{html.escape(str(value))}</td></tr>"
            for key, value in fields if value is not None
        ) + "</table>"

    def progress(self):
        self._record = self._request("GET")
        return self._record["progress"]

    def cancel(self):
        self._record = self._request("DELETE")

    def _interrupt(self):
        try:
            self.cancel()
        except Exception:
            pass

    def wait(self, timeout=None):
        """Wait for a terminal state. Cancellation returns the job with state CANCELLED."""
        end = None if timeout is None else time.monotonic() + timeout
        try:
            while self.state not in _DONE:
                left = None if end is None else end - time.monotonic()
                if left is not None and left <= 0:
                    raise TimeoutError("Timed out waiting for the job")
                # Leave room for HTTP overhead within both the socket and caller deadlines.
                budget = min(x for x in (left, self._session.timeout, 10) if x is not None)
                wait_ms = max(0, int(budget * 500))
                self._record = self._request("GET", f"?wait_ms={wait_ms}", timeout=left)
        except KeyboardInterrupt:
            self._interrupt()
            raise
        if self.state == "FAILED":
            raise self._failure()
        return self

    def _failure(self, fallback=None):
        envelope = self._record.get("error_envelope") if isinstance(self._record.get("error_envelope"), dict) else None
        fields = error_fields(envelope) if envelope is not None else {}
        error_detail = self._record.get("error_detail") if isinstance(self._record.get("error_detail"), dict) else None
        if error_detail is not None:
            detail_fields = error_fields(error_detail)
            for key, value in detail_fields.items():
                if fields.get(key) in (None, ()) and value not in (None, ()):
                    fields[key] = value
        code = self._record.get("error_code") or fields.get("code")
        fields["code"] = code
        detail = self._record.get("error") or (envelope.get("message") if envelope else None) or fallback or self.state
        return GooseError(f"[{code}] {detail}" if code else detail, job_id=self.job_id, **fields)

    def _stream_failure(self):
        try:
            self._record = self._request("GET", timeout=1)
        except (GooseError, OSError, http.client.HTTPException):
            pass
        return self._failure("Arrow IPC result stream ended before completion")

    def result(self):
        if not self._stream:
            self._materialized()
        try:
            wait_ms = int(500 * min(x for x in (self._session.timeout, 10) if x is not None))
            suffix = f"/results?wait_ms={wait_ms}" if self._stream else "/results"
            while self.state not in ("FAILED", "CANCELLED"):
                source = self._request("GET", suffix, arrow=True)
                if not isinstance(source, dict):
                    if self._stream:
                        source.job_error = self._stream_failure
                    return Reader(source, self._interrupt).result()
                if not self._stream or source.get("job_id") != self._record["job_id"] or "state" not in source:
                    raise GooseError("Unexpected response while opening an Arrow result")
                self._record = source
            raise self._failure()
        except KeyboardInterrupt:
            self._interrupt()
            raise
