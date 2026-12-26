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
