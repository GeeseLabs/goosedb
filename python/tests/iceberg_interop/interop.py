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

"""Shared test data, and the comparisons between the two engines."""

import json
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import NamedTuple
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.transforms import parse_transform
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
    TimestamptzType,
    TimeType,
    UUIDType,
)

UTC = timezone.utc


class Column(NamedTuple):
    """A column with two values, each as a Python object and as a GooseDB SQL literal."""

    name: str
    type: object
    sql_type: str | None  # None when CREATE TABLE cannot declare the type
    arrow_format: str  # of the GooseDB result
    values: tuple
    literals: tuple


COLUMNS = [
    Column("c_bool", BooleanType(), "BOOLEAN", "b", (True, False), ("TRUE", "FALSE")),
    Column("c_int", IntegerType(), "INT", "i", (2**31 - 1, -(2**31)), ("2147483647", "-2147483648")),
    Column("c_long", LongType(), "BIGINT", "l", (2**63 - 1, -(2**53) - 1),
           ("9223372036854775807", "-9007199254740993")),
    Column("c_float", FloatType(), "REAL", "f", (1.5, -(2.0**-126)),
           ("CAST(1.5 AS REAL)", "CAST(-1.1754943508222875e-38 AS REAL)")),
    Column("c_double", DoubleType(), "DOUBLE", "g", (0.1, -1.7976931348623157e308),
           ("CAST(0.1 AS DOUBLE)", "CAST(-1.7976931348623157e308 AS DOUBLE)")),
    Column("c_decimal", DecimalType(10, 2), "DECIMAL(10, 2)", "d:10,2",
           (Decimal("12345678.90"), Decimal("-99999999.99")),
           ("CAST('12345678.90' AS DECIMAL(10, 2))", "CAST('-99999999.99' AS DECIMAL(10, 2))")),
    Column("c_date", DateType(), "DATE", "tdD", (date(2026, 2, 28), date(1969, 12, 31)),
           ("DATE '2026-02-28'", "DATE '1969-12-31'")),
    Column("c_time", TimeType(), "TIME", "l", (time(12, 30, 1, 5), time(0, 0)), ("45001000005", "0")),
    Column("c_timestamp", TimestampType(), "TIMESTAMP", "tsu:UTC",
           (datetime(2026, 2, 28, 23, 59, 59, 999999), datetime(1969, 12, 31, 23, 59, 59, 1)),
           ("TIMESTAMP '2026-02-28 23:59:59.999999'", "TIMESTAMP '1969-12-31 23:59:59.000001'")),
    Column("c_timestamptz", TimestamptzType(), "TIMESTAMPTZ", "tsu:UTC",
           (datetime(2026, 3, 1, 4, 5, 6, 7, tzinfo=UTC), datetime(1960, 1, 1, tzinfo=UTC)),
           ("TIMESTAMPTZ '2026-03-01 04:05:06.000007+00:00'", "TIMESTAMPTZ '1960-01-01 00:00:00+00:00'")),
    Column("c_string", StringType(), "VARCHAR", "u", ("grüße 🪿", ""), ("'grüße 🪿'", "''")),
    Column("c_binary", BinaryType(), "VARBINARY", "z", (b"\x00\xff\x80", b""), ("X'00ff80'", "X''")),
    Column("c_uuid", UUIDType(), None, "u",
           (UUID("f79c3e09-677c-4bbd-a479-3f349cb785e7"), UUID(int=0)),
           ("'f79c3e09-677c-4bbd-a479-3f349cb785e7'", "'00000000-0000-0000-0000-000000000000'")),
    Column("c_fixed", FixedType(16), None, "z", (bytes(range(240, 256)), bytes(16)),
           ("X'f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff'", "X'00000000000000000000000000000000'")),
]
DECLARABLE = [column for column in COLUMNS if column.sql_type]


def typed_schema(columns):
    return Schema(
        NestedField(1, "id", LongType(), required=True),
        *(NestedField(index, column.name, column.type, required=False)
          for index, column in enumerate(columns, 2)),
    )


def typed_rows(columns):
    """Rows 0 and 1 hold the values of each column, and row 2 only NULLs."""
    return [{"id": row} | {column.name: (*column.values, None)[row] for column in columns}
            for row in range(3)]


def typed_values_sql(columns):
    rows = zip(*((*column.literals, "NULL") for column in columns), strict=True)
    return ", ".join(f"({', '.join((str(row), *literals))})" for row, literals in enumerate(rows))


# Rows that spread over every partition transform, with values before 1970 and NULLs.
EVENT_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "at", TimestampType(), required=False),
    NestedField(3, "name", StringType(), required=False),
)
EVENT_COLUMNS = "id BIGINT, at TIMESTAMP, name VARCHAR"
EVENTS = [
    {"id": row, "at": datetime(2023 + row % 3, 1 + row % 12, 1 + row, row), "name": f"key{row % 4}-{row}"}
    for row in range(12)
] + [
    {"id": -7, "at": datetime(1969, 12, 31, 23, 30), "name": "old"},
    {"id": None, "at": None, "name": None},
]
# Transform, source column, and the SQL that declares it.
PARTITIONS = {
    "identity": ("identity", "name", "name"),
    "year": ("year", "at", "year(at)"),
    "month": ("month", "at", "month(at)"),
    "day": ("day", "at", "day(at)"),
    "hour": ("hour", "at", "hour(at)"),
    "bucket": ("bucket[8]", "id", "bucket(8, id)"),
    "truncate": ("truncate[4]", "name", "truncate(4, name)"),
}


def event_values_sql(events=EVENTS):
    def literal(value):
        if value is None:
            return "NULL"
        return f"TIMESTAMP '{value}'" if isinstance(value, datetime) else repr(value)

    return ", ".join(f"({', '.join(map(literal, event.values()))})" for event in events)


def event_spec(partition):
    transform, source, _ = PARTITIONS[partition]
    return PartitionSpec(PartitionField(
        EVENT_SCHEMA.find_field(source).field_id, 1000, parse_transform(transform), "part"))


def arrow_table(rows, schema):
    """An Arrow table with the types PyIceberg writes for `schema`."""
    storage = [{name: value.bytes if isinstance(value, UUID) else value for name, value in row.items()}
               for row in rows]
    return pa.Table.from_pylist(storage, schema=schema.as_arrow())


def value_types(schema):
    """An Arrow schema without the offset width of its strings and binaries, which Iceberg ignores."""
    narrow = {pa.large_string(): pa.string(), pa.large_binary(): pa.binary()}
    return pa.schema([field.with_type(narrow.get(field.type, field.type)) for field in schema])


def ordered(rows, key="id"):
    return sorted(rows, key=lambda row: (row[key] is not None, row[key]))


def pyiceberg_rows(table, **scan):
    return ordered(table.scan(**scan).to_arrow().to_pylist())


def goose_rows(connection, sql):
    return ordered(connection.sql(sql).to_pylist())


def as_goose(rows):
    """Converts PyIceberg values to the SQL types GooseDB documents for them."""
    def convert(value):
        match value:
            case datetime(tzinfo=None):
                return value.replace(tzinfo=UTC)
            case time():
                return ((value.hour * 60 + value.minute) * 60 + value.second) * 10**6 + value.microsecond
            case UUID():
                return str(value)
        return value

    return [{name: convert(value) for name, value in row.items()} for row in rows]


def lineage(metadata):
    """Snapshot IDs from the root to the current snapshot, with their ordering checked."""
    snapshots = {snapshot.snapshot_id: snapshot for snapshot in metadata.snapshots}
    chain = []
    current = metadata.current_snapshot_id
    while current is not None:
        chain.append(snapshots[current])
        current = snapshots[current].parent_snapshot_id
    chain.reverse()
    numbers = [snapshot.sequence_number for snapshot in chain]
    assert numbers == sorted(set(numbers)), numbers
    assert numbers[-1] == metadata.last_sequence_number
    times = [snapshot.timestamp_ms for snapshot in chain]
    assert times == sorted(times), times
    return [snapshot.snapshot_id for snapshot in chain]


def pruned_files(connection, sql):
    """Data files that GooseDB skipped for a query, and the number it considered."""
    def scans(node):
        if "planned_pruned_files" in node["metrics"]:
            yield node["metrics"]["planned_pruned_files"]
        for child in node["children"]:
            yield from scans(child)

    (plan,), = connection.sql(f"EXPLAIN ANALYZE FORMAT JSON {sql}").fetchall()
    (counts,) = scans(json.loads(plan))
    pruned, total = counts.split("/")
    return int(pruned), int(total)


def check_partition_values(table):
    """Recomputes every partition value from the rows of its data file."""
    schema = table.schema()
    (field,) = table.spec().fields
    source = schema.find_field(field.source_id)
    transform = field.transform.transform(source.field_type)
    files = [task.file for task in table.scan().plan_files()]
    for file in files:
        with table.io.new_input(file.file_path).open() as data:
            values = pq.read_table(data, columns=[source.name], partitioning=None)[source.name]
        converted = {transform(to_internal(value)) for value in values.to_pylist()}
        assert converted == {file.partition[0]}, file.file_path
    return len(files)


def to_internal(value):
    """The Iceberg in-memory form of a timestamp: microseconds since 1970."""
    if isinstance(value, datetime):
        delta = value.replace(tzinfo=None) - datetime(1970, 1, 1)
        return (delta.days * 86400 + delta.seconds) * 10**6 + delta.microseconds
    return value


def open_table(metadata_location):
    return StaticTable.from_metadata(metadata_location)


def latest_metadata(root):
    """The newest metadata file of a table that GooseDB wrote by path."""
    version = (root / "metadata" / "version-hint.text").read_text().strip()
    return (root / "metadata" / f"v{version}.metadata.json").as_uri()


def sql_catalog(database, warehouse):
    return SqlCatalog("local", uri=f"sqlite:///{database}", warehouse=warehouse.as_uri())
