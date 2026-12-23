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

"""A loopback Iceberg REST catalog backed by PyIceberg's SQL catalog.

PyIceberg parses every request, checks the commit requirements and applies the metadata
updates, so a commit GooseDB sends is judged by the reference implementation. The server
covers the namespace and table routes that the suite uses and has no authentication.
"""

import json
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

from pyiceberg.catalog.rest import CreateTableRequest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import (
    CommitFailedException,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchNamespaceError,
    NoSuchTableError,
    TableAlreadyExistsError,
)
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC
from pyiceberg.table import CommitTableRequest
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER


class NoSuchRoute(Exception):
    """The server does not implement the requested route."""


STATUS = {
    NoSuchRoute: 404,
    NoSuchNamespaceError: 404,
    NoSuchTableError: 404,
    NamespaceAlreadyExistsError: 409,
    NamespaceNotEmptyError: 409,
    TableAlreadyExistsError: 409,
    CommitFailedException: 409,
}


class _Routes:
    """The catalog operations, one method per route."""

    def __init__(self, catalog):
        self.catalog = catalog
        self.lock = threading.Lock()

    def dispatch(self, method, path, body):
        parts = [unquote(part) for part in path.strip("/").split("/")]
        match method, parts:
            case "GET", ["v1", "config"]:
                return {"defaults": {}, "overrides": {}}
            case "GET", ["v1", "namespaces"]:
                return {"namespaces": [list(name) for name in self.catalog.list_namespaces()]}
            case "POST", ["v1", "namespaces"]:
                properties = body.get("properties") or {}
                self.catalog.create_namespace(tuple(body["namespace"]), properties)
                return {"namespace": body["namespace"], "properties": properties}
            case "GET", ["v1", "namespaces", namespace]:
                levels = namespace.split("\x1f")
                return {"namespace": levels,
                        "properties": self.catalog.load_namespace_properties(tuple(levels))}
            case "DELETE", ["v1", "namespaces", namespace]:
                self.catalog.drop_namespace(tuple(namespace.split("\x1f")))
                return None
            case "GET", ["v1", "namespaces", namespace, "tables"]:
                tables = self.catalog.list_tables(tuple(namespace.split("\x1f")))
                return {"identifiers": [{"namespace": list(name[:-1]), "name": name[-1]}
                                        for name in tables]}
            case "POST", ["v1", "namespaces", namespace, "tables"]:
                return self.create(tuple(namespace.split("\x1f")), body)
            case "GET", ["v1", "namespaces", namespace, "tables", name]:
                return _table(self.catalog.load_table((*namespace.split("\x1f"), name)))
            case "POST", ["v1", "namespaces", namespace, "tables", name]:
                return self.commit((*namespace.split("\x1f"), name), body)
            case "DELETE", ["v1", "namespaces", namespace, "tables", name]:
                self.catalog.drop_table((*namespace.split("\x1f"), name))
                return None
        # Clients probe optional routes, such as views, and expect a missing one to be absent.
        raise NoSuchRoute(f"{method} {path}")

    def create(self, namespace, body):
        # The model requires the keys that the protocol lets a client omit.
        optional = {"location": None, "partition-spec": None, "write-order": None}
        request = CreateTableRequest.model_validate(optional | body)
        create = self.catalog._create_staged_table if request.stage_create else self.catalog.create_table
        return _table(create(
            (*namespace, request.name),
            request.table_schema,
            request.location,
            request.partition_spec or UNPARTITIONED_PARTITION_SPEC,
            request.write_order or UNSORTED_SORT_ORDER,
            request.properties,
        ))

    def commit(self, identifier, body):
        request = CommitTableRequest.model_validate(body)
        committed = self.catalog.commit_table(
            _Target(identifier), request.requirements, request.updates)
        return json.loads(committed.model_dump_json(by_alias=True))


class _Target:
    """The part of a table that a catalog commit reads: its identifier."""

    def __init__(self, identifier):
        self.identifier = identifier

    def name(self):
        return self.identifier


def _table(table):
    return {
        "metadata-location": table.metadata_location,
        "metadata": json.loads(table.metadata.model_dump_json(by_alias=True)),
        "config": {},
    }


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # Send each response as one segment, which avoids a delayed acknowledgement per request.
    wbufsize = -1
    disable_nagle_algorithm = True

    def _serve(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length)
        routes = self.server.routes
        try:
            # One request at a time: a lost race shows up as a failed requirement, never as a
            # database lock timeout.
            with routes.lock:
                payload = routes.dispatch(
                    self.command, urlsplit(self.path).path, json.loads(raw) if raw else None)
            status = 204 if payload is None else 200
        except Exception as error:  # every failure must reach the client as a protocol error
            status = next((code for kind, code in STATUS.items() if isinstance(error, kind)), 400)
            payload = {"error": {"message": str(error), "type": type(error).__name__, "code": status}}
        body = b"" if payload is None else json.dumps(payload).encode()
        self.send_response(status)
        if payload is not None:
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = do_DELETE = _serve

    def log_message(self, format, *args):
        pass


@contextmanager
def serve(directory):
    """Serves a catalog that keeps its tables under `directory`. Yields its URI."""
    warehouse = directory / "warehouse"
    warehouse.mkdir()
    catalog = SqlCatalog("rest", uri=f"sqlite:///{directory / 'catalog.db'}", warehouse=warehouse.as_uri())
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    server.daemon_threads = True
    server.routes = _Routes(catalog)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
        catalog.close()
