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

"""Tables written by GooseDB and read by PyIceberg."""

import interop
import pygoose
import pytest
from interop import DECLARABLE, EVENT_COLUMNS, EVENTS, PARTITIONS, as_goose, goose_rows, pyiceberg_rows
from pyiceberg.expressions import EqualTo, IsNull
from pyiceberg.types import DoubleType, LongType, NestedField, StringType
from row_deletes import commit_row_deletes

pytestmark = pytest.mark.parametrize("version", [2, 3])


def create_events(warehouse, version, name="events", partition=None):
    clause = f"PARTITION BY ({PARTITIONS[partition][2]})" if partition else ""
    warehouse.sql(f"CREATE TABLE lake.db.{name} ({EVENT_COLUMNS}) USING ICEBERG {clause} "
                  f"WITH (FORMAT_VERSION = {version})")


def insert_events(warehouse, events, name="events"):
    warehouse.sql(f"INSERT INTO lake.db.{name} VALUES {interop.event_values_sql(events)}")


def test_primitive_types_and_nulls(warehouse, version):
    columns = ", ".join(f"{column.name} {column.sql_type}" for column in DECLARABLE)
    warehouse.sql(f"CREATE TABLE lake.db.types (id BIGINT NOT NULL, {columns}) USING ICEBERG "
                  f"WITH (FORMAT_VERSION = {version})")
    empty = warehouse.load("types")
    assert empty.format_version == version
    assert empty.schema() == interop.typed_schema(DECLARABLE)
    assert empty.scan().to_arrow().num_rows == 0

    warehouse.sql(f"INSERT INTO lake.db.types VALUES {interop.typed_values_sql(DECLARABLE)}")
    table = warehouse.load("types")
    result = table.scan().to_arrow()
    assert interop.value_types(result.schema) == interop.value_types(table.schema().as_arrow())
    assert interop.ordered(result.to_pylist()) == interop.typed_rows(DECLARABLE)


@pytest.mark.parametrize("column", DECLARABLE, ids=lambda column: str(column.type))
def test_filters_use_goosedb_bounds(warehouse, version, column):
    warehouse.sql(f"CREATE TABLE lake.db.filtered (id BIGINT NOT NULL, {column.name} {column.sql_type}) "
                  f"USING ICEBERG WITH (FORMAT_VERSION = {version})")
    for row, literal in enumerate((*column.literals, "NULL")):
        warehouse.sql(f"INSERT INTO lake.db.filtered VALUES ({row}, {literal})")
    table = warehouse.load("filtered")
    for row, value in enumerate(column.values):
        literal = value.isoformat() if hasattr(value, "isoformat") else value
        scan = table.scan(row_filter=EqualTo(column.name, literal))
        assert [found["id"] for found in scan.to_arrow().to_pylist()] == [row]
        assert len(list(scan.plan_files())) < 3
    scan = table.scan(row_filter=IsNull(column.name))
    assert [found["id"] for found in scan.to_arrow().to_pylist()] == [2]
    assert len(list(scan.plan_files())) == 1


def test_batches_form_a_snapshot_lineage(warehouse, version):
    create_events(warehouse, version)
    for start in range(0, len(EVENTS), 5):
        insert_events(warehouse, EVENTS[start:start + 5])
    table = warehouse.load("events")
    assert pyiceberg_rows(table) == interop.ordered(EVENTS)
    snapshots = interop.lineage(table.metadata)
    counts = [table.scan(snapshot_id=snapshot).to_arrow().num_rows for snapshot in snapshots]
    assert counts == [5, 10, 14]
    totals = [table.snapshot_by_id(snapshot).summary["total-records"] for snapshot in snapshots]
    assert totals == ["5", "10", "14"]
    if version == 3:
        assert [table.snapshot_by_id(snapshot).first_row_id for snapshot in snapshots] == [0, 5, 10]
        assert table.metadata.next_row_id == 14


def test_create_table_as_select(warehouse, version):
    warehouse.sql(f"CREATE TABLE lake.db.series USING ICEBERG WITH (FORMAT_VERSION = {version}) AS "
                  "SELECT x AS id, x * 0.5e0 AS half, CAST(x AS VARCHAR) AS label FROM range(0, 50000) r(x)")
    table = warehouse.load("series").scan().to_arrow().sort_by("id")
    assert table["id"].to_pylist() == list(range(50000))
    assert table["half"].to_pylist() == [value * 0.5 for value in range(50000)]
    assert table["label"].to_pylist() == [str(value) for value in range(50000)]


def test_create_or_replace(warehouse, version):
    create_events(warehouse, version, partition="bucket")
    insert_events(warehouse, EVENTS)
    before = warehouse.load("events")
    warehouse.sql("CREATE OR REPLACE TABLE lake.db.events (id BIGINT, name VARCHAR, score DOUBLE) USING ICEBERG "
                  f"WITH (FORMAT_VERSION = {version})")
    replaced = warehouse.load("events")
    assert replaced.metadata.table_uuid == before.metadata.table_uuid
    # Columns that survive keep their field IDs. A new column never reuses one.
    assert list(replaced.schema().fields) == [
        NestedField(1, "id", LongType(), required=False),
        NestedField(3, "name", StringType(), required=False),
        NestedField(4, "score", DoubleType(), required=False),
    ]
    assert replaced.spec().is_unpartitioned()
    assert replaced.scan().to_arrow().num_rows == 0

    warehouse.sql("INSERT INTO lake.db.events VALUES (1, 'new', 2.5)")
    current = warehouse.load("events")
    assert pyiceberg_rows(current) == [{"id": 1, "name": "new", "score": 2.5}]
    old = before.current_snapshot().snapshot_id
    assert pyiceberg_rows(current, snapshot_id=old) == interop.ordered(EVENTS)


def test_insert_overwrite(warehouse, version):
    create_events(warehouse, version, partition="month")
    insert_events(warehouse, EVENTS)
    warehouse.sql(f"INSERT OVERWRITE lake.db.events VALUES {interop.event_values_sql(EVENTS[:3])}")
    table = warehouse.load("events")
    assert pyiceberg_rows(table) == EVENTS[:3]
    old, _ = interop.lineage(table.metadata)
    assert pyiceberg_rows(table, snapshot_id=old) == interop.ordered(EVENTS)


@pytest.mark.parametrize("partition", [
    pytest.param(name, marks=pytest.mark.xfail(
        strict=True, raises=pygoose.GooseError,
        reason="The `iceberg` warehouse catalog rejects day(...) values, which path and REST tables accept"))
    if name == "day" else name
    for name in PARTITIONS
])
def test_partitioned_writes(warehouse, version, partition):
    create_events(warehouse, version, partition=partition)
    insert_events(warehouse, EVENTS[:7])
    insert_events(warehouse, EVENTS[7:])
    table = warehouse.load("events")
    transform, column, _ = PARTITIONS[partition]
    (field,) = table.spec().fields
    assert str(field.transform) == transform
    assert table.schema().find_field(field.source_id).name == column
    files = interop.check_partition_values(table)
    assert pyiceberg_rows(table) == interop.ordered(EVENTS)
    for event in EVENTS[:-1]:
        value = event[column].isoformat() if column == "at" else event[column]
        scan = table.scan(row_filter=EqualTo(column, value))
        assert scan.to_arrow().to_pylist() == [event]
        assert len(list(scan.plan_files())) < files


def test_optimize(warehouse, version):
    create_events(warehouse, version, partition="bucket")
    for event in EVENTS:
        insert_events(warehouse, [event])
    before = warehouse.load("events")
    warehouse.sql("OPTIMIZE TABLE lake.db.events (DATA, FORCE)")
    after = warehouse.load("events")
    partitions = {tuple(task.file.partition) for task in before.scan().plan_files()}
    assert len(list(before.scan().plan_files())) == len(EVENTS)
    assert interop.check_partition_values(after) == len(partitions)
    assert pyiceberg_rows(after) == interop.ordered(EVENTS)
    assert after.current_snapshot().summary.operation.value == "replace"
    assert interop.lineage(after.metadata) == [*interop.lineage(before.metadata), after.current_snapshot().snapshot_id]
    assert pyiceberg_rows(after, snapshot_id=before.current_snapshot().snapshot_id) == interop.ordered(EVENTS)

    warehouse.sql("OPTIMIZE TABLE lake.db.events (MANIFESTS, EXPIRE_SNAPSHOTS, RETAIN_LAST 1, OLDER_THAN '0s')")
    expired = warehouse.load("events")
    assert len(expired.metadata.snapshots) == 1
    assert pyiceberg_rows(expired) == interop.ordered(EVENTS)


def test_row_deletes_and_compaction(tmp_path, goose, version):
    """Positional deletes in v2 and deletion vectors in v3 hide the same rows from both engines."""
    root = tmp_path / "deleted"
    goose.sql(f"CREATE TABLE deleted ({EVENT_COLUMNS}) USING ICEBERG PARTITION BY (year(at)) "
              f"LOCATION '{root}' WITH (FORMAT_VERSION = {version})").fetchall()
    goose.sql(f"INSERT INTO deleted VALUES {interop.event_values_sql()}").fetchall()
    written = interop.open_table(interop.latest_metadata(root))
    first, second, *_ = [task.file for task in written.scan().plan_files() if task.file.record_count > 2]
    metadata = commit_row_deletes(
        written.metadata_location, {first.file_path: [0, 2], second.file_path: [1]})

    table = interop.open_table(metadata)
    kinds = {file.file_format.value for task in table.scan().plan_files() for file in task.delete_files}
    assert kinds == {"PUFFIN" if version == 3 else "PARQUET"}
    expected = pyiceberg_rows(table)
    assert len(expected) == len(EVENTS) - 3
    assert goose_rows(goose, f"SELECT * FROM '{root}'") == as_goose(expected)

    goose.sql(f"OPTIMIZE TABLE '{root}' (DATA, FORCE)").fetchall()
    compacted = interop.open_table(interop.latest_metadata(root))
    assert not any(task.delete_files for task in compacted.scan().plan_files())
    assert pyiceberg_rows(compacted) == expected


@pytest.mark.xfail(
    strict=True, raises=FileNotFoundError,
    reason="GooseDB percent-encodes local file paths in manifests, which PyIceberg reads verbatim")
@pytest.mark.parametrize("value", ["a b", "a/b", "50%", "k=v", "ü"])
def test_escaped_partition_paths(warehouse, version, value):
    create_events(warehouse, version, partition="identity")
    event = EVENTS[0] | {"name": value}
    insert_events(warehouse, [event])
    assert goose_rows(warehouse.goose, "SELECT * FROM lake.db.events") == as_goose([event])
    assert pyiceberg_rows(warehouse.load("events")) == [event]
