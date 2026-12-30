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

"""Behavior specific to GooseDB, run through dbt against a real engine."""

import json
from datetime import datetime, timezone

import pytest
from dbt.adapters.base import BaseAdapter
from dbt.tests.util import relation_from_name, run_dbt, write_file


def rows(project, name, columns="*"):
    relation = relation_from_name(project.adapter, name)
    return project.run_sql(f"select {columns} from {relation} order by 1", fetch="all")


def list_relations(project):
    return {r.identifier: r.type for r in project.adapter.list_relations_without_caching(
        project.adapter.Relation.create(database=project.database, schema=project.test_schema))}


def names(project):
    with project.adapter.connection_named("_test"):
        return list_relations(project)


def model(config, sql):
    settings = ", ".join(f"{key}={value!r}" for key, value in config.items())
    return "{{ config(" + settings + ") }}\n" + sql


class TestIncrementalStrategies:
    # The first run infers its types and nullability from literals. Later runs add nulls.
    source = """
    {% if not is_incremental() %}
      select * from (values (1, 'a', 'x', date '2026-01-05'), (2, 'b', 'x', date '2026-02-05'),
                            (3, 'c', 'y', date '2026-02-06')) as t(id, name, part, day)
    {% else %}
      select * from (values (2, 'B', 'x', date '2026-02-07'), (4, null, null, date '2026-03-01'))
        as t(id, name, part, day)
    {% endif %}
    """
    literal = """
    {% if not is_incremental() %} select 1 as id, 'a' as name
    {% else %} select cast(null as bigint) as id, 'n' || '{{ var("run") }}' as name {% endif %}
    """

    @pytest.fixture(scope="class")
    def models(self):
        def incremental(**config):
            return model({"materialized": "incremental", **config}, self.source)

        return {
            "appended.sql": incremental(),
            "keyed.sql": incremental(unique_key="id"),
            "key_expression.sql": incremental(unique_key=["id", "upper(name)"],
                                              incremental_strategy="delete+insert"),
            "predicated.sql": incremental(unique_key="id", incremental_strategy="delete+insert",
                                          incremental_predicates=["DBT_INTERNAL_DEST.part = 'y'"]),
            "replaced.sql": incremental(incremental_strategy="insert_overwrite"),
            "by_column.sql": incremental(incremental_strategy="insert_overwrite", partition_by="part"),
            "by_month.sql": incremental(incremental_strategy="insert_overwrite",
                                        partition_by=["month(day)"],
                                        table_properties={"format_version": 2, "comment": "it's"}),
            "null_keys.sql": model({"materialized": "incremental", "unique_key": "id"}, self.literal),
        }

    def test_strategies(self, project):
        assert len(run_dbt(["run", "--vars", "run: 0"])) == 8
        assert rows(project, "keyed", "id, name") == [(1, "a"), (2, "b"), (3, "c")]
        results = run_dbt(["run", "--vars", "run: 1"])
        written = {r.node.name: r.adapter_response["rows_affected"] for r in results}
        assert written["appended"] == 2 and written["replaced"] == 2

        assert rows(project, "appended", "id, name") == [(1, "a"), (2, "b"), (2, "B"), (3, "c"), (4, None)]
        assert rows(project, "keyed", "id, name") == [(1, "a"), (2, "B"), (3, "c"), (4, None)]
        assert rows(project, "key_expression", "id, name") == [(1, "a"), (2, "B"), (3, "c"), (4, None)]
        # Row 2 matches the key but not the predicate, so the old row stays.
        assert rows(project, "predicated", "id, name") == [
            (1, "a"), (2, "b"), (2, "B"), (3, "c"), (4, None)]
        assert rows(project, "replaced", "id, name") == [(2, "B"), (4, None)]
        assert rows(project, "by_column", "id, name") == [(2, "B"), (3, "c"), (4, None)]
        assert rows(project, "by_month", "id, name") == [(1, "a"), (2, "B"), (4, None)]

        # A null key matches nothing, and it must not remove other rows.
        run_dbt(["run", "--select", "null_keys", "--vars", "run: 2"])
        assert rows(project, "null_keys", "name") == [("a",), ("n1",), ("n2",)]

        run_dbt(["run", "--full-refresh", "--vars", "run: 3"])
        assert rows(project, "keyed", "id, name") == [(1, "a"), (2, "b"), (3, "c")]
        # Staging tables do not outlive a run.
        assert set(names(project)) == {
            "appended", "keyed", "key_expression", "predicated", "replaced", "by_column",
            "by_month", "null_keys"}


class TestUnsupportedOptions:
    @pytest.fixture(scope="class")
    def models(self):
        incremental = {"materialized": "incremental", "unique_key": "id"}
        sql = "select 1 as id"
        return {
            "merged.sql": model({**incremental, "incremental_strategy": "merge"}, sql),
            "bucketed.sql": model({**incremental, "incremental_strategy": "insert_overwrite",
                                   "partition_by": "bucket(4, id)"}, sql),
        }

    def test_errors_keep_the_data(self, project):
        result, = run_dbt(["run", "--select", "merged"], expect_pass=False)
        assert "merge" in result.message and "not valid" in result.message
        run_dbt(["run", "--select", "bucketed"])
        result, = run_dbt(["run", "--select", "bucketed"], expect_pass=False)
        assert "bucket(4, id)" in result.message
        assert rows(project, "bucketed") == [(1,)]


class TestReplaceRelationType:
    @pytest.fixture(scope="class")
    def models(self):
        return {"thing.sql": model({"materialized": "view"}, "select 1 as id")}

    def test_switch(self, project):
        def switch(kind, sql, expect_pass=True):
            write_file(model({"materialized": kind}, sql), project.project_root, "models", "thing.sql")
            return run_dbt(["run"], expect_pass=expect_pass)

        run_dbt(["run"])
        assert names(project) == {"thing": "view"}
        for number, kind in enumerate(["table", "view", "incremental", "view", "table", "table"], 2):
            switch(kind, f"select {number} as id")
            assert names(project) == {"thing": "view" if kind == "view" else "table"}
            assert rows(project, "thing") == [(number,)]
        # The new query is checked before the old table is dropped.
        switch("view", "select missing from nowhere", expect_pass=False)
        assert rows(project, "thing") == [(7,)]


class TestHooksAndSeeds:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {"people.csv": "id,name,score,joined,active\n"
                              "1,O'Brien,1.5,2026-01-01,true\n2,\"a;b $1\",,,false\n3,,2,2026-01-03,\n"}

    @pytest.fixture(scope="class")
    def models(self):
        hook = "insert into {{ ref('people') }} (id, name, score, joined, active) values (%d, 'h', null, null, null)"
        return {"hooked.sql": model({
            "materialized": "table",
            "pre_hook": [{"sql": hook % 10, "transaction": False}, {"sql": hook % 11}],
            "post_hook": [{"sql": hook % 12, "transaction": False}, {"sql": hook % 13}],
        }, "select id from {{ ref('people') }}")}

    def test_seed_and_hooks(self, project):
        for _ in range(2):  # The second run truncates and reloads.
            run_dbt(["seed"])
            loaded = rows(project, "people")
            assert [r[:3] for r in loaded] == [(1, "O'Brien", 1.5), (2, "a;b $1", None), (3, None, 2.0)]
            assert [r[4] for r in loaded] == [True, False, None]
        run_dbt(["run"])
        assert [r[0] for r in rows(project, "hooked")] == [1, 2, 3, 10, 11]
        assert [r[0] for r in rows(project, "people")] == [1, 2, 3, 10, 11, 12, 13]


class TestContract:
    @pytest.fixture(scope="class")
    def models(self):
        columns = [
            {"name": "id", "data_type": "bigint", "constraints": [{"type": "not_null"}]},
            {"name": "price", "data_type": "decimal(10, 2)"},
            {"name": "label", "data_type": "string"},
        ]
        sql = ("select cast(1.5 as decimal(10, 2)) as price, 'a' as label, "
               "cast({{ var('id', 1) }} as bigint) as id")
        kinds = ("table", "incremental", "view")
        return {
            **{f"{kind}_model.sql": model(
                {"materialized": kind, "on_schema_change": "append_new_columns"}, sql) for kind in kinds},
            "schema.yml": json.dumps({"models": [
                {"name": f"{kind}_model", "config": {"contract": {"enforced": True}}, "columns": columns}
                for kind in kinds]}),
        }

    def test_contract(self, project):
        run_dbt(["run"])
        relation = relation_from_name(project.adapter, "table_model")
        assert [r[:3] for r in project.run_sql(f"describe {relation}", fetch="all")] == [
            ("id", "BIGINT", False), ("price", "DECIMAL(10,2)", True), ("label", "VARCHAR", True)]
        result, = run_dbt(["run", "-s", "table_model", "--vars", "id: 'null'"], expect_pass=False)
        assert "null" in result.message.lower()
        assert len(rows(project, "table_model")) == 1
        write_file("select 1 as id", project.project_root, "models", "table_model.sql")
        result, = run_dbt(["run", "-s", "table_model"], expect_pass=False)
        assert "contract" in result.message


SNAPSHOT = """
{%% snapshot history %%}
  {{ config(target_schema=schema, unique_key='id', %s) }}
  select * from {{ ref('people') }}
{%% endsnapshot %%}
"""


hard_deletes = pytest.mark.skipif(not hasattr(BaseAdapter, "get_hard_deletes_behavior"),
                                  reason="hard_deletes needs dbt 1.9")


class SnapshotCase:
    config = ""

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"people.csv": "id,name,at\n1,a,2026-01-01\n2,b,2026-01-01\n3,c,2026-01-01\n"}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {"history.sql": SNAPSHOT % self.config}

    def change(self, project, csv):
        write_file(csv, project.project_root, "seeds", "people.csv")
        run_dbt(["seed", "--full-refresh"])
        run_dbt(["snapshot"])

    def history(self, project, columns):
        relation = relation_from_name(project.adapter, "history")
        return project.run_sql(f"select {columns} from {relation} order by id, dbt_valid_from", fetch="all")


@hard_deletes
class TestSnapshotHardDeletes(SnapshotCase):
    config = "strategy='check', check_cols='all', hard_deletes='invalidate'"

    def test_history(self, project):
        run_dbt(["seed"])
        for _ in range(2):  # Nothing changed the second time.
            run_dbt(["snapshot"])
            assert self.history(project, "id, dbt_valid_to is null") == [(1, True), (2, True), (3, True)]
        # Change 1, delete 2, keep 3, add 4 and a column.
        self.change(project, "id,name,at,city\n1,A,2026-01-02,x\n3,c,2026-01-01,\n4,d,2026-01-02,y\n")
        history = self.history(project, "id, name, city, dbt_valid_to is null")
        assert (1, "a", None, False) in history and (1, "A", "x", True) in history
        assert (2, "b", None, False) in history and (4, "d", "y", True) in history
        assert set(names(project)) == {"people", "history"}


@hard_deletes
class TestSnapshotNewRecord(SnapshotCase):
    config = ("strategy='timestamp', updated_at='at', hard_deletes='new_record', "
              "dbt_valid_to_current=\"cast('9999-12-31' as timestamp)\"")

    def test_history(self, project):
        run_dbt(["seed"])
        run_dbt(["snapshot"])
        current = datetime(9999, 12, 31, tzinfo=timezone.utc)
        self.change(project, "id,name,at\n1,A,2026-01-02\n3,c,2026-01-01\n")
        columns = "id, name, dbt_is_deleted, dbt_valid_to"
        history = [(i, n, d, v == current) for i, n, d, v in self.history(project, columns)]
        assert history == [(1, "a", "False", False), (1, "A", "False", True), (2, "b", "False", False),
                           (2, "b", "True", True), (3, "c", "False", True)]
        # Reactivate 2 with its original timestamp, then repeat the unchanged snapshot.
        self.change(project, "id,name,at\n1,A,2026-01-02\n2,b,2026-01-01\n3,c,2026-01-01\n")
        run_dbt(["snapshot"])
        versions = [(scd, deleted, end) for i, scd, deleted, end in
                    self.history(project, "id, dbt_scd_id, dbt_is_deleted, dbt_valid_to") if i == 2]
        assert len(versions) == len({scd for scd, _, _ in versions}) == 3
        assert [deleted for _, deleted, end in versions if end == current] == ["False"]


class TestRelationMaintenance:
    def test_methods(self, project):
        adapter = project.adapter
        old, new, view = (relation_from_name(adapter, n) for n in ('Old "name"', "new", "seen"))
        old, new = old.incorporate(type="table"), new.incorporate(type="table")
        view = view.incorporate(type="view")
        with adapter.connection_named("_test"):
            adapter.execute(f"create table {old} as (select 1 as id, 1.25 as \"Price\", 'x' as t)")
            adapter.execute(f"create view {view} as (select * from {old})")
            assert adapter.check_schema_exists(project.database, project.test_schema)
            assert not adapter.check_schema_exists(project.database, "absent")
            assert [(c.name, c.data_type) for c in adapter.get_columns_in_relation(old)] == [
                ("id", "BIGINT"), ("Price", "DECIMAL(3,2)"), ("t", "VARCHAR")]
            assert adapter.get_columns_in_relation(new) == []

            adapter.alter_column_type(old, "Price", "double")
            assert adapter.get_columns_in_relation(old)[1].dtype == "DOUBLE"
            adapter.rename_relation(old, new)
            assert set(list_relations(project)) == {"new", "seen"}
            assert adapter.execute(f"select * from {new}", fetch=True)[1].rows[0].values() == (1, 1.25, "x")
            with pytest.raises(Exception, match="cannot rename the view"):
                adapter.rename_relation(view, old)

            adapter.truncate_relation(new)
            assert adapter.execute(f"select count(*) from {new}", fetch=True)[1].rows[0][0] == 0
            adapter.drop_relation(view)
            adapter.drop_relation(new)
            assert list_relations(project) == {}


class TestMemoryCatalog:
    """`dbt build` without a workspace. Relations last as long as the process."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self):
        return {"type": "goosedb", "threads": 4}

    @pytest.fixture(scope="class")
    def unique_schema(self):
        return "default"

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"raw.csv": "id,name\n1,a\n2,b\n"}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {"raw_history.sql": (SNAPSHOT % "strategy='check', check_cols='all'")
                .replace("'people'", "'raw'").replace("snapshot history", "snapshot raw_history")}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "stage.sql": model({"materialized": "view"}, "select * from {{ ref('raw') }}"),
            "eph.sql": model({"materialized": "ephemeral"}, "select * from {{ ref('stage') }}"),
            "final.sql": model({"materialized": "table"}, "select [id] as ids, * from {{ ref('eph') }}"),
            "grown.sql": model({"materialized": "incremental", "unique_key": "id"},
                               "select * from {{ ref('stage') }}"),
            "schema.yml": json.dumps({"models": [
                {"name": "final", "columns": [{"name": "id", "tests": ["unique", "not_null"]}]}]}),
        }

    def test_build(self, project):
        for _ in range(2):
            assert len(run_dbt(["build"])) == 7
            assert rows(project, "final", "id, name") == [(1, "a"), (2, "b")]
            assert rows(project, "grown") == [(1, "a"), (2, "b")]
            assert names(project) == {"raw": "table", "stage": "view", "final": "table",
                                      "grown": "table", "raw_history": "table"}
        assert "raw" in {n["metadata"]["name"] for n in run_dbt(["docs", "generate"]).to_dict()["nodes"].values()}
