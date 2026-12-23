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

"""Tables written by PyIceberg and read by GooseDB."""

import time

import interop
import pyarrow as pa
import pygoose
import pytest
from interop import COLUMNS, EVENT_SCHEMA, EVENTS, PARTITIONS, as_goose, goose_rows, pyiceberg_rows
from pyiceberg.expressions import EqualTo
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import BucketTransform
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
)
from row_deletes import commit_row_deletes


def test_primitive_types_and_nulls(catalog, goose):
    schema = interop.typed_schema(COLUMNS)
    rows = interop.typed_rows(COLUMNS)
    table = catalog.create_table("db.types", schema)
    table.append(interop.arrow_table(rows, schema))

    result = goose.sql(f"SELECT * FROM '{table.location()}' ORDER BY id")
    fields = [(field.name, field.format, field.nullable) for field in result.schema]
    assert fields == [("id", "l", False)] + [(c.name, c.arrow_format, True) for c in COLUMNS]
    assert result.to_pylist() == as_goose(rows)
    assert as_goose(pyiceberg_rows(table)) == as_goose(rows)


@pytest.mark.parametrize("column", COLUMNS, ids=lambda column: str(column.type))
def test_filters_use_pyiceberg_bounds(catalog, goose, column):
    schema = interop.typed_schema([column])
    table = catalog.create_table("db.filtered", schema)
    # One file per row, so that each literal is compared with the bounds of all three.
    for row in interop.typed_rows([column]):
        table.append(interop.arrow_table([row], schema))
    for row, literal in enumerate(column.literals):
        query = f"SELECT id FROM '{table.location()}' WHERE {column.name} = {literal}"
        assert goose.sql(query).fetchall() == [(row,)]
        pruned, total = interop.pruned_files(goose, query)
        assert total == 3
        # PyIceberg records no NaN counts, without which GooseDB keeps floating-point files.
        assert pruned >= 1 or isinstance(column.type, (FloatType, DoubleType))
    assert goose.sql(
        f"SELECT id FROM '{table.location()}' WHERE {column.name} IS NULL").fetchall() == [(2,)]


def test_nested_types(catalog, goose):
    point = StructType(
        NestedField(10, "x", DoubleType(), required=False),
        NestedField(11, "label", StringType(), required=False),
    )
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "point", point, required=False),
        NestedField(3, "tags", ListType(12, StringType(), element_required=False), required=False),
        NestedField(4, "counts", MapType(13, StringType(), 14, LongType(), value_required=False),
                    required=False),
        NestedField(5, "path", ListType(15, StructType(
            NestedField(16, "n", IntegerType(), required=False),
            NestedField(17, "ok", BooleanType(), required=False),
        ), element_required=False), required=False),
    )
    rows = [
        {"id": 1, "point": {"x": 0.5, "label": "a"}, "tags": ["t", None, ""],
         "counts": {"k": 2**53 + 1, "none": None}, "path": [{"n": 1, "ok": True}, {"n": None, "ok": False}]},
        {"id": 2, "point": {"x": None, "label": None}, "tags": [], "counts": {}, "path": [None]},
        # PyIceberg stores a NULL list of structs as an empty list.
        {"id": 3, "point": None, "tags": None, "counts": None, "path": []},
    ]
    table = catalog.create_table("db.nested", schema)
    table.append(pa.Table.from_pylist(
        [row | {"counts": row["counts"] and list(row["counts"].items())} for row in rows],
        schema=table.schema().as_arrow()))

    source = f"'{table.location()}'"
    assert goose_rows(goose, f"SELECT * FROM {source}") == rows
    assert goose.sql(
        f"SELECT id FROM {source} WHERE CAST(point['label'] AS VARCHAR) = 'a'").fetchall() == [(1,)]


@pytest.mark.parametrize("partition", PARTITIONS)
def test_partition_pruning(catalog, goose, partition):
    table = catalog.create_table("db.events", EVENT_SCHEMA, partition_spec=interop.event_spec(partition))
    table.append(interop.arrow_table(EVENTS, EVENT_SCHEMA))
    source = f"'{table.location()}'"
    files = interop.check_partition_values(table)
    assert files > 1

    assert goose_rows(goose, f"SELECT * FROM {source}") == as_goose(interop.ordered(EVENTS))
    column = PARTITIONS[partition][1]
    for event in EVENTS[:-1]:
        literal = f"TIMESTAMP '{event['at']}'" if column == "at" else repr(event[column])
        query = f"SELECT * FROM {source} WHERE {column} = {literal}"
        value = event[column].isoformat() if column == "at" else event[column]
        expected = pyiceberg_rows(table, row_filter=EqualTo(column, value))
        assert goose_rows(goose, query) == as_goose(expected) == as_goose([event])
        pruned, total = interop.pruned_files(goose, query)
        assert total == files and pruned >= 1


def test_partition_evolution(catalog, goose):
    table = catalog.create_table("db.respec", EVENT_SCHEMA, partition_spec=interop.event_spec("month"))
    table.append(interop.arrow_table(EVENTS[:6], EVENT_SCHEMA))
    with table.update_spec() as update:
        update.remove_field("part")
        update.add_field("id", BucketTransform(4), "id_bucket")
    table.append(interop.arrow_table(EVENTS[6:], EVENT_SCHEMA))

    source = f"'{table.location()}'"
    assert goose_rows(goose, f"SELECT * FROM {source}") == as_goose(interop.ordered(EVENTS))
    for event in (EVENTS[2], EVENTS[8]):
        query = f"SELECT * FROM {source} WHERE id = {event['id']} AND at = TIMESTAMP '{event['at']}'"
        assert goose_rows(goose, query) == as_goose([event])


def test_time_travel(catalog, goose):
    table = catalog.create_table("db.history", EVENT_SCHEMA)
    table.append(interop.arrow_table(EVENTS[:2], EVENT_SCHEMA))
    time.sleep(0.005)  # snapshot timestamps have millisecond precision
    table.append(interop.arrow_table(EVENTS[2:4], EVENT_SCHEMA))
    time.sleep(0.005)
    table.overwrite(interop.arrow_table(EVENTS[4:5], EVENT_SCHEMA))

    source = f"'{table.location()}'"
    history = {}
    for entry in table.history():
        expected = as_goose(pyiceberg_rows(table, snapshot_id=entry.snapshot_id))
        history[entry.snapshot_id] = len(expected)
        for clause in (
            f"FOR SYSTEM_VERSION AS OF {entry.snapshot_id}",
            f"VERSION AS OF {entry.snapshot_id}",
            f"FOR SYSTEM_TIME AS OF {_timestamp(entry.timestamp_ms)}",
        ):
            assert goose_rows(goose, f"SELECT * FROM {source} {clause}") == expected, clause
    # An overwrite commits a delete snapshot and then an append.
    assert list(history.values()) == [2, 4, 0, 1]
    with pytest.raises(pygoose.GooseError):
        goose.sql(f"SELECT * FROM {source} FOR SYSTEM_VERSION AS OF 1").fetchall()


def _timestamp(milliseconds):
    moment = interop.datetime.fromtimestamp(milliseconds / 1000, interop.UTC)
    return f"TIMESTAMP '{moment:%Y-%m-%d %H:%M:%S.%f}'"


def test_schema_evolution(catalog, goose):
    table = catalog.create_table("db.evolved", Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "before", StringType(), required=False),
        NestedField(3, "n", IntegerType(), required=False),
        NestedField(4, "reused", StringType(), required=False),
    ))
    table.append(pa.table({"id": [1], "before": ["a"], "n": pa.array([5], pa.int32()), "reused": ["x"]}))
    original = table.current_snapshot().snapshot_id
    with table.update_schema() as update:
        update.rename_column("before", "after")
        update.update_column("n", LongType())
        update.delete_column("reused")
        update.add_column("added", DoubleType())
    # A new column that reuses a dropped name has a new field ID and no historical values.
    with table.update_schema() as update:
        update.add_column("reused", LongType())
        update.move_first("added")
    table.append(pa.table({"added": [1.5], "id": [2], "after": ["b"], "n": [2**40], "reused": [7]}))

    source = f"'{table.location()}'"
    result = goose.sql(f"SELECT * FROM {source} ORDER BY id")
    assert result.columns == ("added", "id", "after", "n", "reused")
    assert result.fetchall() == [(None, 1, "a", 5, None), (1.5, 2, "b", 2**40, 7)]
    for predicate, ids in (("added IS NULL", [1]), ("after = 'a'", [1]), ("n > 5", [2]), ("reused = 7", [2])):
        assert goose.sql(f"SELECT id FROM {source} WHERE {predicate}").fetchall() == [(i,) for i in ids]
    past = goose.sql(f"SELECT * FROM {source} FOR SYSTEM_VERSION AS OF {original}")
    assert past.columns == ("id", "before", "n", "reused")
    assert past.fetchall() == [(1, "a", 5, "x")]


def test_copy_on_write_changes(catalog, goose):
    table = catalog.create_table(
        "db.changed", EVENT_SCHEMA, partition_spec=interop.event_spec("bucket"),
        sort_order=SortOrder(SortField(1, interop.parse_transform("identity"))))
    table.append(interop.arrow_table(EVENTS, EVENT_SCHEMA))
    table.delete("id < 3")
    table.overwrite(interop.arrow_table([EVENTS[0]], EVENT_SCHEMA), overwrite_filter="id == 5")

    expected = [event for event in EVENTS if event["id"] in (None, 0, 3, 4, *range(6, 12))]
    assert goose_rows(goose, f"SELECT * FROM '{table.location()}'") == as_goose(interop.ordered(expected))
    assert pyiceberg_rows(table) == interop.ordered(expected)


def test_positional_deletes(catalog, goose):
    table = catalog.create_table("db.deleted", EVENT_SCHEMA, partition_spec=interop.event_spec("year"))
    table.append(interop.arrow_table(EVENTS, EVENT_SCHEMA))
    first, second, *_ = [task.file for task in table.scan().plan_files() if task.file.record_count > 2]
    metadata = commit_row_deletes(
        table.metadata_location, {first.file_path: [0, 2], second.file_path: [1]})

    expected = pyiceberg_rows(interop.open_table(metadata))
    assert len(expected) == len(EVENTS) - 3
    for source in (metadata, table.location()):
        assert goose_rows(goose, f"SELECT * FROM '{source}'") == as_goose(expected)


@pytest.mark.xfail(
    strict=True, raises=pygoose.GooseError,
    reason="GooseDB percent-decodes local file paths in manifests, which PyIceberg stores verbatim")
@pytest.mark.parametrize("value", ["a/b", "50%", "k=v", "ü"])
def test_escaped_partition_paths(catalog, goose, value):
    table = catalog.create_table("db.escaped", EVENT_SCHEMA, partition_spec=interop.event_spec("identity"))
    event = EVENTS[0] | {"name": value}
    table.append(interop.arrow_table([event], EVENT_SCHEMA))
    assert pyiceberg_rows(table) == [event]
    assert goose_rows(goose, f"SELECT * FROM '{table.location()}'") == as_goose([event])


@pytest.mark.xfail(
    strict=True, raises=pygoose.GooseError,
    reason="REGISTER TABLE requires the manifest header `schema-id`, which PyIceberg does not write")
def test_register_table(warehouse):
    root = warehouse.root / "imported"
    with interop.sql_catalog(warehouse.root.parent / "catalog.db", root) as catalog:
        catalog.create_namespace("db")
        table = catalog.create_table("db.events", EVENT_SCHEMA)
        table.append(interop.arrow_table(EVENTS, EVENT_SCHEMA))
    warehouse.sql(f"REGISTER TABLE lake.db.events USING ICEBERG LOCATION '{table.location()}'")
    assert goose_rows(warehouse.goose, "SELECT * FROM lake.db.events") == as_goose(interop.ordered(EVENTS))
