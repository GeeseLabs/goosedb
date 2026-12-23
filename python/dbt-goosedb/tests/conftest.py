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

"""Run the suite against an embedded warehouse, or a coordinator named by GOOSEDB_TEST_URL.

A coordinator needs a writable Iceberg catalog called `lake`.
"""

import os

import pygoose
import pytest

pytest_plugins = ["dbt.tests.fixtures.project"]


def pytest_collection_modifyitems(items):
    embedded = pygoose._ffi.find_library_path() is not None
    remote = "GOOSEDB_TEST_URL" in os.environ
    for item in items:
        in_memory = item.cls is not None and item.cls.__name__ == "TestMemoryCatalog"
        if "functional" in item.path.parts and not embedded and (in_memory or not remote):
            item.add_marker(pytest.mark.skip(reason="No embedded library"))


@pytest.fixture(scope="class")
def dbt_profile_target(tmp_path_factory):
    if url := os.environ.get("GOOSEDB_TEST_URL"):
        return {"type": "goosedb", "threads": 4, "url": url, "catalog": "lake",
                "token": os.environ.get("GOOSEDB_TEST_TOKEN")}
    root = tmp_path_factory.mktemp("workspace")
    (root / "warehouse").mkdir()
    goosefile = root / "Goosefile.toml"
    goosefile.write_text(
        '[defaults]\ncatalog = "lake"\n'
        '[catalogs.lake]\ntype = "iceberg"\nuri = "./warehouse"\nread_only = false\n',
        encoding="utf-8",
    )
    return {"type": "goosedb", "threads": 4, "path": str(goosefile), "catalog": "lake"}
