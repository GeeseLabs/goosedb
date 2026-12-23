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

"""Tables of an Iceberg REST catalog that both engines write.

The catalog is the server named by ICEBERG_REST_URI, or the loopback server in
`rest_catalog.py`, whose metadata updates PyIceberg applies.
"""

from concurrent.futures import ThreadPoolExecutor

import interop
import pygoose
import pytest
from interop import COLUMNS, EVENT_COLUMNS, EVENT_SCHEMA, EVENTS, PARTITIONS, as_goose, goose_rows, pyiceberg_rows
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import BucketTransform, DayTransform
from pyiceberg.types import DoubleType


@pytest.fixture(params=[2, 3])
def version(request, rest):
    if request.param == 3 and not rest.live:
        pytest.skip("PyIceberg cannot apply v3 commits. Set ICEBERG_REST_URI to a server that can")
    return request.param


@pytest.mark.parametrize("partition", [None, *PARTITIONS])
def test_round_trip(rest, partition):
    """PyIceberg creates and appends, GooseDB appends and compacts, and both read every row."""
    options = {"partition_spec": interop.event_spec(partition)} if partition else {}
    table = rest.create("events", EVENT_SCHEMA, **options)
    name = rest.name("events")
    table.append(interop.arrow_table(EVENTS[:4], EVENT_SCHEMA))
    table.append(interop.arrow_table(EVENTS[4:8], EVENT_SCHEMA))
    assert goose_rows(rest.goose, f"SELECT * FROM {name}") == as_goose(EVENTS[:8])

    for start in (8, 11):
        rest.sql(f"INSERT INTO {name} VALUES {interop.event_values_sql(EVENTS[start:start + 3])}")
    table.refresh()
    assert pyiceberg_rows(table) == interop.ordered(EVENTS)
    written = interop.lineage(table.metadata)
    assert len(written) == 4
    files = len(list(table.scan().plan_files()))
    if partition:
        assert interop.check_partition_values(table) == files

    rest.sql(f"OPTIMIZE TABLE {name} (DATA, FORCE)")
    table.refresh()
    assert pyiceberg_rows(table) == interop.ordered(EVENTS)
    compacted = interop.lineage(table.metadata)
    assert compacted[:-1] == written
    remaining = len(list(table.scan().plan_files()))
    if partition:
        partitions = {tuple(task.file.partition) for task in table.scan().plan_files()}
        assert interop.check_partition_values(table) == len(partitions) == remaining
    else:
        assert remaining == 1 < files

    extra = [{"id": 100, "at": None, "name": "after"}]
    table.append(interop.arrow_table(extra, EVENT_SCHEMA))
    rows = interop.ordered(EVENTS + extra)
    assert interop.lineage(table.metadata)[:-1] == compacted
    assert goose_rows(rest.goose, f"SELECT * FROM {name}") == as_goose(rows)
    for snapshot, count in zip(interop.lineage(table.metadata), (4, 8, 11, 14, 14, 15), strict=True):
        past = goose_rows(rest.goose, f"SELECT * FROM {name} FOR SYSTEM_VERSION AS OF {snapshot}")
        assert len(past) == count
        assert past == as_goose(pyiceberg_rows(table, snapshot_id=snapshot))


def test_primitive_types_and_nulls(rest):
    """GooseDB appends every type, including those its CREATE TABLE cannot declare."""
    schema = interop.typed_schema(COLUMNS)
    table = rest.create("types", schema)
    name = rest.name("types")
    rest.sql(f"INSERT INTO {name} VALUES {interop.typed_values_sql(COLUMNS)}")
    table.refresh()
    rows = interop.typed_rows(COLUMNS)
    result = table.scan().to_arrow()
    assert interop.value_types(result.schema) == interop.value_types(schema.as_arrow())
    assert interop.ordered(result.to_pylist()) == rows

    table.append(interop.arrow_table([row | {"id": row["id"] + 3} for row in rows], schema))
    everything = rows + [row | {"id": row["id"] + 3} for row in rows]
    assert goose_rows(rest.goose, f"SELECT * FROM {name}") == as_goose(everything)
    rest.sql(f"OPTIMIZE TABLE {name} (ALL, FORCE)")
    assert pyiceberg_rows(table.refresh()) == everything


@pytest.mark.parametrize("values", [("'not-a-uuid'", "NULL"), ("NULL", "X'00'")])
def test_invalid_uuid_and_fixed_values_commit_nothing(rest, values):
    columns = [column for column in COLUMNS if column.sql_type is None]
    table = rest.create("strict", interop.typed_schema(columns))
    with pytest.raises(pygoose.GooseError, match="is not valid for Iceberg column"):
        rest.sql(f"INSERT INTO {rest.name('strict')} VALUES (1, {', '.join(values)})")
    assert table.refresh().current_snapshot() is None


def test_goosedb_writes_each_format_version(rest, version):
    spec = PartitionSpec(
        PartitionField(2, 1000, DayTransform(), "at_day"),
        PartitionField(1, 1001, BucketTransform(4), "id_bucket"),
    )
    table = rest.create("written", EVENT_SCHEMA, partition_spec=spec, properties={"format-version": str(version)})
    assert table.format_version == version
    name = rest.name("written")
    rest.sql(f"INSERT INTO {name} VALUES {interop.event_values_sql(EVENTS[:9])}")
    rest.sql(f"INSERT INTO {name} VALUES {interop.event_values_sql(EVENTS[9:])}")
    rest.sql(f"OPTIMIZE TABLE {name} (DATA, FORCE)")
    table.refresh()
    assert table.format_version == version
    assert pyiceberg_rows(table) == interop.ordered(EVENTS)
    snapshots = [table.snapshot_by_id(snapshot) for snapshot in interop.lineage(table.metadata)]
    assert [snapshot.summary.operation.value for snapshot in snapshots] == ["append", "append", "replace"]
    if version == 3:
        assert [snapshot.first_row_id for snapshot in snapshots[:2]] == [0, 9]
        assert table.metadata.next_row_id >= len(EVENTS)
    rest.sql(f"OPTIMIZE TABLE {name} (ALL, FORCE)")
    assert pyiceberg_rows(table.refresh()) == interop.ordered(EVENTS)


def test_replace_and_drop(rest, version):
    before = rest.create("replaced", EVENT_SCHEMA, properties={"format-version": str(version)})
    name = rest.name("replaced")
    rest.sql(f"INSERT INTO {name} VALUES {interop.event_values_sql(EVENTS)}")
    old = before.refresh().current_snapshot().snapshot_id
    rest.sql(f"CREATE OR REPLACE TABLE {name} USING ICEBERG WITH (FORMAT_VERSION = {version}) AS "
             "SELECT CAST(2 AS BIGINT) AS id, 2.5e0 AS score")
    after = rest.load("replaced")
    assert after.metadata.table_uuid == before.metadata.table_uuid
    assert [(field.field_id, field.name) for field in after.schema().fields] == [(1, "id"), (4, "score")]
    assert pyiceberg_rows(after) == [{"id": 2, "score": 2.5}]
    assert pyiceberg_rows(after, snapshot_id=old) == interop.ordered(EVENTS)

    rest.sql(f"DROP TABLE {name}")
    with pytest.raises(NoSuchTableError):
        rest.load("replaced")


def expect_failure_on_live_server(rest, request, reason):
    if rest.live:
        request.applymarker(pytest.mark.xfail(strict=True, raises=pygoose.GooseError, reason=reason))


def test_goosedb_creates_the_table(rest, request):
    expect_failure_on_live_server(
        rest, request, "GooseDB rejects the `file:/path` metadata location that Java returns for a local table")
    name = rest.name("created")
    rest.sql(f"CREATE TABLE {name} ({EVENT_COLUMNS}) USING ICEBERG PARTITION BY (day(at), bucket(4, id)) "
             "WITH (FORMAT_VERSION = 2)")
    table = rest.load("created")
    assert table.schema() == EVENT_SCHEMA
    assert [str(field.transform) for field in table.spec().fields] == ["day", "bucket[4]"]
    rest.sql(f"INSERT INTO {name} VALUES {interop.event_values_sql(EVENTS[1:])}")
    table.refresh()
    table.append(interop.arrow_table(EVENTS[:1], EVENT_SCHEMA))
    assert pyiceberg_rows(table) == interop.ordered(EVENTS)
    assert goose_rows(rest.goose, f"SELECT * FROM {name}") == as_goose(interop.ordered(EVENTS))


def test_create_table_creates_its_namespace(rest, request):
    expect_failure_on_live_server(
        rest, request, "GooseDB adds a missing namespace only if staging fails, but Java stages without checking it")
    rest.catalog.drop_namespace(rest.namespace)
    rest.sql(f"CREATE TABLE {rest.name('first')} USING ICEBERG WITH (FORMAT_VERSION = 2) AS SELECT 1 AS id")
    assert pyiceberg_rows(rest.load("first")) == [{"id": 1}]


def test_schema_evolution_between_appends(rest):
    table = rest.create("evolved", EVENT_SCHEMA)
    name = rest.name("evolved")
    rest.sql(f"INSERT INTO {name} VALUES {interop.event_values_sql(EVENTS[:1])}")
    table.refresh()
    with table.update_schema() as update:
        update.rename_column("name", "title")
        update.add_column("score", DoubleType())
    rest.sql(f"INSERT INTO {name} VALUES (1, NULL, 'new', 1.5e0)")
    table.refresh()
    first = {"id": 0, "at": EVENTS[0]["at"], "title": EVENTS[0]["name"], "score": None}
    assert pyiceberg_rows(table) == [first, {"id": 1, "at": None, "title": "new", "score": 1.5}]
    assert goose_rows(rest.goose, f"SELECT * FROM {name}") == as_goose(pyiceberg_rows(table))


def test_concurrent_writers_lose_no_rows(rest):
    """Each engine rebases on the commits of the other.

    A writer retries four times, so four appends of the other engine cannot exhaust it.
    """
    appends = 4
    rest.create("shared", EVENT_SCHEMA)
    name = rest.name("shared")

    def write_pyiceberg():
        table = rest.load("shared")
        for row in range(appends):
            table.append(interop.arrow_table([{"id": row, "at": None, "name": "pyiceberg"}], EVENT_SCHEMA))

    def write_goosedb():
        for row in range(appends):
            rest.sql(f"INSERT INTO {name} VALUES ({row + appends}, NULL, 'goosedb')")

    with ThreadPoolExecutor(2) as pool:
        for writer in [pool.submit(write_pyiceberg), pool.submit(write_goosedb)]:
            writer.result()
    table = rest.load("shared")
    rows = pyiceberg_rows(table)
    assert [row["id"] for row in rows] == list(range(2 * appends))
    assert goose_rows(rest.goose, f"SELECT * FROM {name}") == as_goose(rows)
    assert len(interop.lineage(table.metadata)) == 2 * appends


def test_expected_snapshot_rejects_a_stale_write(rest):
    table = rest.create("guarded", EVENT_SCHEMA)
    table.append(interop.arrow_table(EVENTS[:1], EVENT_SCHEMA))
    stale = table.current_snapshot().snapshot_id
    table.append(interop.arrow_table(EVENTS[1:2], EVENT_SCHEMA))
    with pytest.raises(pygoose.GooseError) as error:
        rest.sql(f"INSERT INTO {rest.name('guarded')} WITH ('expected_snapshot_id' = '{stale}') "
                 f"VALUES {interop.event_values_sql(EVENTS[2:3])}")
    assert error.value.code == "cas_conflict"
    assert pyiceberg_rows(table.refresh()) == EVENTS[:2]


def test_metadata_relations_match(rest):
    table = rest.create("inspected", EVENT_SCHEMA)
    name = rest.name("inspected")
    table.append(interop.arrow_table(EVENTS[:5], EVENT_SCHEMA))
    rest.sql(f"INSERT INTO {name} VALUES {interop.event_values_sql(EVENTS[5:])}")
    table.refresh()
    snapshots = rest.sql(f"SELECT snapshot_id, parent_id, operation FROM {name}.snapshots ORDER BY committed_at")
    assert snapshots == [
        (snapshot["snapshot_id"], snapshot["parent_id"], snapshot["operation"])
        for snapshot in table.inspect.snapshots().to_pylist()
    ]
    files = rest.sql(f"SELECT record_count, file_size_in_bytes FROM {name}.files ORDER BY record_count")
    expected = [(file["record_count"], file["file_size_in_bytes"]) for file in table.inspect.files().to_pylist()]
    assert files == sorted(expected)
