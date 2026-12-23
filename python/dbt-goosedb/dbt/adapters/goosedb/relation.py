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

"""Relation names of the form catalog.schema.identifier."""

from dataclasses import dataclass

from dbt.adapters.base.relation import BaseRelation, InformationSchema


@dataclass(frozen=True, eq=False, repr=False)
class GooseDBRelation(BaseRelation):
    # A subquery needs no alias. Adding one would clash with an alias in the model's SQL.
    require_alias: bool = False

    def quoted(self, identifier):
        quote = self.quote_character
        return f"{quote}{str(identifier).replace(quote, quote * 2)}{quote}"

    def information_schema(self, view_name=None) -> InformationSchema:
        # One information_schema covers every catalog and does not accept a catalog prefix.
        return super().information_schema(view_name).include(database=False)
