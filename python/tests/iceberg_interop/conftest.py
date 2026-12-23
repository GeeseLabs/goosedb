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

import json
import os
import uuid

import interop
import pygoose
import pytest
import rest_catalog
from pyiceberg.catalog.rest import RestCatalog

LIVE_URI = os.environ.get("ICEBERG_REST_URI")


class Warehouse:
    """A local Iceberg warehouse that GooseDB writes as catalog `lake`."""

    def __init__(self, root):
        self.root = root
        root.mkdir()
        self.goose = pygoose.connect(workspace=(
            f"[catalogs.lake]\ntype = 'iceberg'\nuri = '{root}'\nread_only = false\n"))

    def sql(self, sql):
        return self.goose.sql(sql).fetchall()

    def load(self, name):
        """Opens `lake.db.<name>` with PyIceberg at the revision its catalog entry names."""
        entry = json.loads((self.root / "_catalog" / "tables" / "db" / f"{name}.json").read_text())
        return interop.open_table(entry["metadata_location"])


class RestLake:
    """One REST catalog namespace, opened by both engines."""

    def __init__(self, uri, live):
        self.live = live
        self.namespace = f"interop_{uuid.uuid4().hex[:12]}"
        self.catalog = RestCatalog("rest", uri=uri)
        self.catalog.create_namespace(self.namespace)
        self.goose = pygoose.connect(workspace=(
            f"[catalogs.lake]\ntype = 'iceberg_rest'\nuri = '{uri}'\nread_only = false\n"))

    def sql(self, sql):
        return self.goose.sql(sql).fetchall()

    def name(self, table):
        return f"lake.{self.namespace}.{table}"

    def create(self, table, schema, **options):
        return self.catalog.create_table((self.namespace, table), schema, **options)

    def load(self, table):
        return self.catalog.load_table((self.namespace, table))


@pytest.fixture
def warehouse(tmp_path):
    warehouse = Warehouse(tmp_path / "goose")
    with warehouse.goose:
        yield warehouse


@pytest.fixture
def goose():
    with pygoose.connect() as connection:
        yield connection


@pytest.fixture
def catalog(tmp_path):
    """A PyIceberg catalog whose tables GooseDB opens by location."""
    root = tmp_path / "pyiceberg"
    root.mkdir()
    with interop.sql_catalog(root / "catalog.db", root) as catalog:
        catalog.create_namespace("db")
        yield catalog


@pytest.fixture(scope="session")
def rest_uri(tmp_path_factory):
    if LIVE_URI:
        yield LIVE_URI
        return
    with rest_catalog.serve(tmp_path_factory.mktemp("rest")) as uri:
        yield uri


@pytest.fixture
def rest(rest_uri):
    lake = RestLake(rest_uri, live=bool(LIVE_URI))
    with lake.goose:
        yield lake
