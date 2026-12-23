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

import pytest
from dbt_common.clients.agate_helper import table_from_data_flat

from dbt.adapters.goosedb import GooseDBAdapter, GooseDBColumn, GooseDBRelation
from dbt.adapters.goosedb.column import arrow_type_name


def test_relation_names():
    relation = GooseDBRelation.create(database="lake", schema="main", identifier='a"b')
    assert relation.render() == '"lake"."main"."a""b"'
    assert relation.include(database=False).render() == '"main"."a""b"'
    assert GooseDBRelation.create(schema="main", identifier="t").render() == '"main"."t"'
    assert relation.quote(database=False, schema=False).render() == 'lake.main."a""b"'
    assert relation.without_identifier().render() == '"lake"."main"'
    assert relation.information_schema("tables").render() == "INFORMATION_SCHEMA.tables"
    assert str(relation.replace(limit=0)) == '(select * from "lake"."main"."a""b" where false limit 0)'


@pytest.mark.parametrize("raw, data_type, kind", [
    ("BIGINT", "BIGINT", "integer"),
    ("INTEGER", "INTEGER", "integer"),
    ("SMALLINT", "SMALLINT", "integer"),
    ("UINT64", "UINT64", "integer"),
    ("DOUBLE", "DOUBLE", "float"),
    ("REAL", "REAL", "float"),
    ("DECIMAL(10,2)", "DECIMAL(10,2)", "numeric"),
    ("DECIMAL(10)", "DECIMAL(10,0)", "numeric"),
    ("VARCHAR", "VARCHAR", "string"),
    ("VARCHAR(20)", "VARCHAR", "string"),
    ("BOOLEAN", "BOOLEAN", None),
    ("DATE", "DATE", None),
    ("TIMESTAMP", "TIMESTAMP", None),
    ("BINARY", "BINARY", None),
    ("VARIANT", "VARIANT", None),
    ("ARRAY<DECIMAL(10,2)>", "ARRAY<DECIMAL(10,2)>", None),
])
def test_column_types(raw, data_type, kind):
    column = GooseDBColumn.from_description('a"b', raw)
    assert (column.quoted, column.data_type) == ('"a""b"', data_type)
    for name in ("integer", "float", "numeric", "string"):
        assert getattr(column, f"is_{name}")() is (name == kind)
    assert column.is_number() is (kind in ("integer", "float", "numeric"))
    assert not column.can_expand_to(GooseDBColumn("c", "VARCHAR", 4000))


@pytest.mark.parametrize("label, data_type", [
    ("string", "VARCHAR"), ("text", "VARCHAR"), ("float", "DOUBLE"), ("int", "INTEGER"),
    ("bigint", "bigint"), ("timestamptz", "TIMESTAMP"), ("decimal(5, 1)", "decimal(5,1)"),
])
def test_type_labels(label, data_type):
    assert GooseDBColumn.create("c", label).data_type == data_type


def test_arrow_formats():
    codes = ["l", "i", "s", "c", "g", "f", "b", "u", "vu", "z", "tdD", "tsu:UTC", "d:10,2", "+l"]
    assert [arrow_type_name(code) for code in codes] == [
        "BIGINT", "INTEGER", "SMALLINT", "TINYINT", "DOUBLE", "REAL", "BOOLEAN", "VARCHAR", "VARCHAR",
        "BINARY", "DATE", "TIMESTAMP", "DECIMAL(10,2)", "+l"]


def test_adapter_basics():
    assert GooseDBAdapter.type() == "goosedb"
    assert GooseDBAdapter.date_function() == "now()"
    assert GooseDBAdapter.is_cancelable()
    assert GooseDBAdapter.quote('a"b') == '"a""b"'


def test_seed_types():
    import agate

    table = agate.Table(
        [["a", 1, 1.5, True]], ["t", "i", "n", "b"],
        [agate.Text(), agate.Number(), agate.Number(), agate.Boolean()])
    assert [GooseDBAdapter.convert_type(table, i) for i in range(4)] == [
        "VARCHAR", "BIGINT", "DOUBLE", "BOOLEAN"]
    dates = agate.Table([[None, None]], ["d", "t"], [agate.Date(), agate.DateTime()])
    assert [GooseDBAdapter.convert_type(dates, i) for i in range(2)] == ["DATE", "TIMESTAMP"]
    integers = table_from_data_flat([{"i": 1}], ["i"])
    assert GooseDBAdapter.convert_type(integers, 0) == "BIGINT"
