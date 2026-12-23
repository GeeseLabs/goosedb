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

"""The GooseDB adapter for dbt."""

from dbt.adapters.base import AdapterPlugin

from dbt.adapters.goosedb.column import GooseDBColumn
from dbt.adapters.goosedb.connections import GooseDBConnectionManager, GooseDBCredentials
from dbt.adapters.goosedb.impl import GooseDBAdapter
from dbt.adapters.goosedb.relation import GooseDBRelation
from dbt.include import goosedb

__all__ = [
    "GooseDBAdapter",
    "GooseDBColumn",
    "GooseDBConnectionManager",
    "GooseDBCredentials",
    "GooseDBRelation",
    "Plugin",
]

Plugin = AdapterPlugin(
    adapter=GooseDBAdapter,  # type: ignore[arg-type]
    credentials=GooseDBCredentials,
    include_path=goosedb.PACKAGE_PATH,
)
