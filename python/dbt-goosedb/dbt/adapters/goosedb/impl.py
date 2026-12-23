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

"""The adapter: metadata, relation maintenance and type conversion."""

from typing import FrozenSet, List, Set, Tuple

from dbt.adapters.base import ConstraintSupport
from dbt.adapters.base.relation import BaseRelation, InformationSchema
from dbt.adapters.sql import SQLAdapter
from dbt_common.contracts.constraints import ConstraintType
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError

from dbt.adapters.goosedb.column import GooseDBColumn
from dbt.adapters.goosedb.connections import GooseDBConnectionManager
from dbt.adapters.goosedb.relation import GooseDBRelation

_CATALOG_COLUMNS = (
    "table_database", "table_schema", "table_name", "table_type", "table_comment", "table_owner",
    "column_name", "column_index", "column_type", "column_comment",
)


class GooseDBAdapter(SQLAdapter):
    ConnectionManager = GooseDBConnectionManager
    Relation = GooseDBRelation
    Column = GooseDBColumn

    CONSTRAINT_SUPPORT = {
        ConstraintType.check: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.not_null: ConstraintSupport.ENFORCED,
        ConstraintType.unique: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.primary_key: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.foreign_key: ConstraintSupport.NOT_SUPPORTED,
    }

    @classmethod
    def date_function(cls) -> str:
        return "now()"

    @classmethod
    def is_cancelable(cls) -> bool:
        return True

    @classmethod
    def quote(cls, identifier: str) -> str:
        return '"{}"'.format(str(identifier).replace('"', '""'))

    def valid_incremental_strategies(self) -> List[str]:
        return ["append", "delete+insert", "insert_overwrite"]

    def check_schema_exists(self, database: str, schema: str) -> bool:
        return schema in self.list_schemas(database)

    def get_columns_in_relation(self, relation: BaseRelation) -> List[GooseDBColumn]:
        try:
            return super().get_columns_in_relation(relation)
        except DbtDatabaseError as error:
            # dbt packages probe for relations that may not exist.
            if getattr(error.__cause__, "code", None) == "table_not_found":
                return []
            raise

    def expand_column_types(self, goal: BaseRelation, current: BaseRelation) -> None:
        """Do nothing. Text columns have no length to widen."""

    def rename_relation(self, from_relation: BaseRelation, to_relation: BaseRelation) -> None:
        # Raise before the relation cache records a rename that cannot happen.
        if from_relation.is_view:
            raise DbtRuntimeError(f"GooseDB cannot rename the view {from_relation}. Create it again.")
        super().rename_relation(from_relation, to_relation)

    def update_column_sql(self, dst_name: str, dst_column: str, clause: str, where_clause=None) -> str:
        # There is no row-level UPDATE. Replace the rows in one commit.
        value = clause if where_clause is None else (
            f"case when {where_clause} then {clause} else {dst_column} end")
        return (f"insert overwrite {dst_name} "
                f"select * replace ({value} as {dst_column}) from {dst_name}")

    def _get_one_catalog(
        self,
        information_schema: InformationSchema,
        schemas: Set[str],
        used_schemas: FrozenSet[Tuple[str, str]],
    ):
        # information_schema silently omits catalogs that cannot be read, and its columns view
        # does not cover persisted views. Describing each relation reports both.
        from dbt_common.clients.agate_helper import table_from_rows

        rows = []
        for schema in sorted(schemas):
            location = self.Relation.create(database=information_schema.database, schema=schema)
            for relation in self.list_relations_without_caching(location):
                kind = "VIEW" if relation.is_view else "BASE TABLE"
                for index, column in enumerate(self.get_columns_in_relation(relation), 1):
                    rows.append((relation.database, relation.schema, relation.identifier, kind, None,
                                 None, column.name, index, column.data_type, None))
        return self._catalog_filter_table(table_from_rows(rows, _CATALOG_COLUMNS), used_schemas)

    @classmethod
    def convert_text_type(cls, agate_table, col_idx: int) -> str:
        return "VARCHAR"

    @classmethod
    def convert_number_type(cls, agate_table, col_idx: int) -> str:
        import agate

        return "DOUBLE" if agate_table.aggregate(agate.MaxPrecision(col_idx)) else "BIGINT"

    @classmethod
    def convert_integer_type(cls, agate_table, col_idx: int) -> str:
        return "BIGINT"

    @classmethod
    def convert_boolean_type(cls, agate_table, col_idx: int) -> str:
        return "BOOLEAN"

    @classmethod
    def convert_datetime_type(cls, agate_table, col_idx: int) -> str:
        return "TIMESTAMP"

    @classmethod
    def convert_date_type(cls, agate_table, col_idx: int) -> str:
        return "DATE"

    @classmethod
    def convert_time_type(cls, agate_table, col_idx: int) -> str:
        return "VARCHAR"
