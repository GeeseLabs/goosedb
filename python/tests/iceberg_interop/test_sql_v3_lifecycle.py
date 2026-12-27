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

import pyarrow.parquet as pq
from interop import lineage, pyiceberg_rows


def test_sql_v3_lifecycle(warehouse):
    sql = warehouse.sql
    sql("CREATE TABLE lake.db.items (id BIGINT, v BIGINT) USING ICEBERG WITH (FORMAT_VERSION = 3)")
    expected = {i: i * 10 for i in range(24)}
    history = []

    def check(*, deleted=0):
        table = warehouse.load("items")
        assert table.format_version == 3
        history.append(table.current_snapshot().snapshot_id)
        assert lineage(table.metadata) == history
        assert pyiceberg_rows(table) == [{"id": i, "v": v} for i, v in expected.items()]
        # A Puffin file can be associated with multiple planned tasks.
        deletes = {dv for task in table.scan().plan_files() for dv in task.delete_files}
        assert all(dv.file_format.value == "PUFFIN" for dv in deletes)
        assert sum(dv.record_count for dv in deletes) == deleted
        return table

    # Sparse mutations keep the original file live with one evolving deletion vector.
    sql("INSERT INTO lake.db.items SELECT i, i * 10 FROM range(24) t(i) ORDER BY i")
    initial = check()
    assert initial.current_snapshot().first_row_id == 0
    assert initial.metadata.next_row_id == 24
    sql("DELETE FROM lake.db.items WHERE id = 1")
    del expected[1]
    check(deleted=1)
    sql("UPDATE lake.db.items SET v = -20 WHERE id = 2")
    expected[2] = -20
    updated = check(deleted=2)
    sql("""MERGE INTO lake.db.items t USING (SELECT 3 AS id UNION ALL SELECT 24) s ON t.id = s.id
           WHEN MATCHED THEN UPDATE SET v = t.v + 1
           WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 240)""")
    expected.update({3: 31, 24: 240})
    merged = check(deleted=3)
    sql("OPTIMIZE TABLE lake.db.items (DATA, FORCE)")
    compacted = check()
    assert compacted.current_snapshot().summary.operation.value == "replace"

    # PyIceberg omits lineage columns from its logical schema. Inspect the physical
    # Parquet rows it selected, resolving inherited IDs by position for the new file.
    def row_ids(table):
        for task in table.scan().plan_files():
            with table.io.new_input(task.file.file_path).open() as stream:
                file = pq.ParquetFile(stream)
                if "_row_id" not in file.schema_arrow.names:
                    continue
                data = file.read(columns=["id", "_row_id"])
                for pos, row in enumerate(data.to_pylist()):
                    rid = row["_row_id"]
                    if rid is None:
                        assert row["id"] == 24
                        rid = table.current_snapshot().first_row_id + pos
                    yield row["id"], rid

    assert list(row_ids(updated)) == [(2, 2)]
    changes = sorted(row_ids(merged))
    assert changes[:2] == [(2, 2), (3, 3)]
    new_id = changes[2][1]
    assert updated.metadata.next_row_id <= new_id < merged.metadata.next_row_id
    assert changes == [(2, 2), (3, 3), (24, new_id)]
    assert sorted(row_ids(compacted)) == [(i, i) for i in range(24) if i != 1] + [(24, new_id)]
    assert pyiceberg_rows(compacted, snapshot_id=history[0]) == [
        {"id": i, "v": i * 10} for i in range(24)]


def test_nested_struct_map_list_roundtrip_sql_dml_and_optimize(warehouse):
    import pyarrow as pa
    from pyiceberg.schema import Schema
    from pyiceberg.types import (
        IntegerType,
        ListType,
        LongType,
        MapType,
        NestedField,
        StringType,
        StructType,
    )

    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(
            2,
            "s",
            StructType(
                NestedField(3, "b", IntegerType(), required=False),
                NestedField(4, "a", StringType(), required=False),
            ),
            required=False,
        ),
        NestedField(
            5,
            "m",
            MapType(6, IntegerType(), 7, StringType(), value_required=False),
            required=False,
        ),
        NestedField(
            8,
            "l",
            ListType(9, IntegerType(), element_required=False),
            required=False,
        ),
    )
    table = warehouse.catalog.create_table(
        ("db", "nested_types"),
        schema=schema,
        properties={"format-version": "3"},
    )
    seed = pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int64()),
            "s": pa.array(
                [{"b": 1, "a": "x"}, {"b": None, "a": "y"}, None],
                pa.struct([("b", pa.int32()), ("a", pa.string())]),
            ),
            "m": pa.array(
                [[(1, "one")], [(10, "ten")], None],
                pa.map_(pa.int32(), pa.string()),
            ),
            "l": pa.array([[1, 2, 3], [], None], pa.list_(pa.int32())),
        }
    )
    table.append(seed)

    sql = warehouse.sql
    # 1. Path extraction terminal NULL normalization: GROUP BY s['b'] collapses
    #    {"b": null} and outer s IS NULL into one SQL NULL bucket.
    grouped = sql(
        "SELECT CAST(s['b'] AS INT) AS k, COUNT(*) AS n "
        "FROM lake.db.nested_types GROUP BY s['b'] ORDER BY k NULLS LAST"
    )
    assert grouped == [{"k": 1, "n": 1}, {"k": None, "n": 2}]

    # 2. GooseDB INSERT, UPDATE, DELETE, MERGE, and OPTIMIZE on the typed nested Iceberg table.
    sql(
        "INSERT INTO lake.db.nested_types VALUES "
        "(4, PARSE_JSON('{\"b\":4,\"a\":\"w\"}'), PARSE_JSON('{\"4\":\"four\"}'), PARSE_JSON('[4,5]'))"
    )
    sql(
        "UPDATE lake.db.nested_types "
        "SET s = PARSE_JSON('{\"b\":20,\"a\":\"y2\"}'), m = PARSE_JSON('{\"20\":\"twenty\"}') "
        "WHERE id = 2"
    )
    sql("DELETE FROM lake.db.nested_types WHERE id = 3")
    sql(
        "MERGE INTO lake.db.nested_types t "
        "USING (SELECT 1 AS id UNION ALL SELECT 5) src ON t.id = src.id "
        "WHEN MATCHED THEN UPDATE SET l = PARSE_JSON('[10,20]') "
        "WHEN NOT MATCHED THEN INSERT (id, s, m, l) VALUES "
        "(src.id, PARSE_JSON('{\"b\":null,\"a\":\"five\"}'), PARSE_JSON('{\"5\":\"five\"}'), PARSE_JSON('[]'))"
    )
    sql("OPTIMIZE TABLE lake.db.nested_types (DATA, FORCE)")

    # 3. PyIceberg reads back exact typed values and PyArrow confirms Parquet schema,
    #    declared struct order (b before a!), and nested PARQUET:field_id metadata.
    refreshed = warehouse.load("nested_types")
    rows = sorted(pyiceberg_rows(refreshed), key=lambda r: r["id"])
    assert rows == [
        {"id": 1, "s": {"b": 1, "a": "x"}, "m": [(1, "one")], "l": [10, 20]},
        {"id": 2, "s": {"b": 20, "a": "y2"}, "m": [(20, "twenty")], "l": []},
        {"id": 4, "s": {"b": 4, "a": "w"}, "m": [(4, "four")], "l": [4, 5]},
        {"id": 5, "s": {"b": None, "a": "five"}, "m": [(5, "five")], "l": []},
    ]
    tasks = list(refreshed.scan().plan_files())
    assert len(tasks) == 1
    with refreshed.io.new_input(tasks[0].file.file_path).open() as stream:
        pf = pq.ParquetFile(stream)
        arrow_s = pf.schema_arrow
        s_field = arrow_s.field("s")
        assert pa.types.is_struct(s_field.type)
        assert [f.name for f in s_field.type] == ["b", "a"]
        assert s_field.metadata[b"PARQUET:field_id"] == b"2"
        assert s_field.type.field("b").metadata[b"PARQUET:field_id"] == b"3"
        assert s_field.type.field("a").metadata[b"PARQUET:field_id"] == b"4"
        m_field = arrow_s.field("m")
        assert pa.types.is_map(m_field.type)
        assert pa.types.is_int32(m_field.type.key_type)
        assert pa.types.is_string(m_field.type.item_type)
        assert m_field.metadata[b"PARQUET:field_id"] == b"5"
        l_field = arrow_s.field("l")
        assert pa.types.is_list(l_field.type)
        assert pa.types.is_int32(l_field.type.value_type)
        assert l_field.metadata[b"PARQUET:field_id"] == b"8"
