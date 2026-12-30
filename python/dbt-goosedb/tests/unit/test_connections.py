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

import json
from multiprocessing import get_context
from secrets import token_hex
from types import SimpleNamespace
from unittest.mock import patch

import pygoose
import pytest
from dbt.adapters.exceptions import FailedToConnectError
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError
from fake_session import WRITE, Session

from dbt.adapters.goosedb import GooseDBConnectionManager, GooseDBCredentials, connections

TOKEN = token_hex()
REMOTE = {"url": "https://db.example.com", "token": TOKEN, "catalog": "lake", "schema": "main"}


def credentials(**fields):
    GooseDBCredentials.validate(fields)
    return GooseDBCredentials.from_dict(fields)


@pytest.fixture
def connect():
    with patch.object(connections, "_EMBEDDED", connections._Embedded()), \
            patch.object(pygoose, "connect") as connect:
        connect.side_effect = lambda *args, **kwargs: Session()
        yield connect


def manager(creds, session=None):
    result = GooseDBConnectionManager(SimpleNamespace(credentials=creds), get_context("spawn"))
    if session is not None:
        with patch.object(pygoose, "connect", return_value=session):
            result.set_connection_name("test")
            result.get_thread_connection().handle.cursor()
    return result


@pytest.mark.parametrize("fields, expected", [
    ({}, (":memory:", None, "memory", "default")),
    ({"path": "Goosefile.toml", "catalog": "lake", "schema": "main"},
     ("Goosefile.toml", None, "lake", "main")),
    ({"workspace": "[defaults]\n", "database": "lake", "schema": "main"},
     (":memory:", None, "lake", "main")),
    ({"url": "goosedb+http://db:8080/", "catalog": "lake", "schema": "main"},
     (None, "http://db:8080/", "lake", "main")),
    ({"url": "goosedb+https://[::1]:8443", "catalog": "lake", "schema": "main"},
     (None, "https://[::1]:8443", "lake", "main")),
    ({"url": "GooseDB+HTTPS://db.example.com", "catalog": "lake", "schema": "main"},
     (None, "https://db.example.com", "lake", "main")),
])
def test_valid_profiles(fields, expected):
    creds = credentials(**fields)
    assert (creds.path, creds.url, creds.database, creds.schema) == expected
    assert creds.type == "goosedb"


@pytest.mark.parametrize("fields, message", [
    ({"path": "Goosefile.toml", "schema": "main"}, "needs the catalog"),
    ({"path": "Goosefile.toml", "catalog": "lake"}, "needs a schema"),
    ({"catalog": "lake", "schema": "main"}, "needs a path or workspace"),
    ({"schema": "main"}, "single schema"),
    ({"path": "a", "workspace": "b", "catalog": "lake", "schema": "main"}, "either path or workspace"),
    ({"path": "a", "token": TOKEN, "catalog": "lake", "schema": "main"}, "requires a url"),
    ({**REMOTE, "path": "Goosefile.toml"}, "either path or url"),
    ({**REMOTE, "catalog": "memory"}, "embedded"),
    ({**REMOTE, "token": " "}, "token is empty"),
    ({**REMOTE, "url": "ftp://db"}, "coordinator url"),
    ({**REMOTE, "url": "https://"}, "coordinator url"),
    ({**REMOTE, "url": "https://db:port"}, "coordinator url"),
    ({**REMOTE, "url": "https://db:0"}, "coordinator url"),
    ({**REMOTE, "url": f"https://db/?token={TOKEN}"}, "token field"),
    ({**REMOTE, "url": f"https://user:{TOKEN}@db"}, "token field"),
])
def test_invalid_profiles(fields, message):
    with pytest.raises(DbtRuntimeError, match=message) as caught:
        credentials(**fields)
    assert TOKEN not in str(caught.value)


def test_token_is_never_shown():
    creds = credentials(**REMOTE, workspace=f'[auth.x]\ntoken = "{TOKEN}"')
    assert "token" not in creds._connection_keys()
    for aliases in (True, False):
        shown = dict(creds.connection_info(with_aliases=aliases))
        assert "token" not in shown and "workspace" not in shown
        assert TOKEN not in json.dumps(shown)
    assert TOKEN not in repr(creds) and TOKEN not in str(creds)
    assert TOKEN not in creds.unique_field


def test_open_remote(connect):
    connections_ = manager(credentials(**REMOTE))
    connection = connections_.set_connection_name("a")
    connection.handle.cursor()
    (url,), options = connect.call_args
    assert url == "https://db.example.com"
    assert TOKEN not in repr(options) and options["token"]() == TOKEN
    connections_.release()
    assert connection.state == "closed"
    with pytest.raises(pygoose.dbapi.InterfaceError, match="closed"):
        connection.handle.cursor()


def test_embedded_databases_are_shared(connect, tmp_path):
    file = credentials(path=str(tmp_path / "Goosefile.toml"), catalog="lake", schema="main")
    for creds in (file, credentials()):
        first, second = manager(creds), manager(creds)
        for item in (first, second):
            item.set_connection_name("a").handle.cursor()
    assert [call.kwargs for call in connect.call_args_list] == [
        {"workspace": file.path}, {"workspace": None}]
    # Closing one file-backed connection must not discard the memory catalog.
    first.cleanup_all()
    manager(credentials()).set_connection_name("b").handle.cursor()
    assert connect.call_count == 2
    manager(file).set_connection_name("b").handle.cursor()
    assert connect.call_count == 3


def test_open_failure_is_redacted(connect):
    connect.side_effect = pygoose.GooseError(f"rejected {TOKEN}")
    connection = manager(credentials(**REMOTE)).set_connection_name("a")
    with pytest.raises(FailedToConnectError) as caught:
        connection.handle.cursor()
    assert TOKEN not in str(caught.value) and "rejected ***" in str(caught.value)
    assert connection.state == "fail"


def test_execute_and_responses():
    session = Session([
        ("insert", (WRITE, [(3, 1, 10, "t")])),
        ("select", ([("id", "l"), ("name", "u")], [(1, "a"), (2, None), (3, "c")])),
    ])
    connections_ = manager(credentials(**REMOTE), session)
    response, table = connections_.execute("insert into t select 1")
    assert (str(response), response.code, response.rows_affected) == ("OK 3", "OK", 3)
    assert len(table.rows) == 0
    response, table = connections_.execute("select * from t", fetch=True)
    assert (str(response), response.rows_affected) == ("OK", None)
    assert table.column_names == ("id", "name") and [tuple(r) for r in table.rows] == [
        (1, "a"), (2, None), (3, "c")]
    assert len(connections_.execute("select * from t", fetch=True, limit=2)[1].rows) == 2
    _, cursor = connections_.add_query("insert into t select 1")
    assert (cursor.rowcount, cursor.fetchone(), cursor.fetchone()) == (3, (3, 1, 10, "t"), None)


def test_transactions_send_no_sql():
    session = Session()
    connections_ = manager(credentials(**REMOTE), session)
    connection = connections_.begin()
    assert connection.transaction_open
    connections_.commit()
    connections_.commit_if_has_connection()
    assert not connection.transaction_open
    connections_.begin()
    connections_.release()
    assert session.statements == [] and session.closed == 1


@pytest.mark.parametrize("error, kind, message", [
    (pygoose.GooseError(f"no table {TOKEN}", code="table_not_found", hint="Check it"),
     DbtDatabaseError, "[table_not_found] no table ***\nHint: Check it"),
    (pygoose.GooseError("[transport] lost", code="transport"), DbtDatabaseError, "[transport] lost"),
    (ValueError("bad value"), DbtRuntimeError, "bad value"),
    (TimeoutError(), DbtRuntimeError, "TimeoutError"),
])
@pytest.mark.parametrize("while_streaming", [False, True])
def test_exceptions(error, kind, message, while_streaming):
    reply = ([("id", "l")], [(1,), error]) if while_streaming else error
    connections_ = manager(credentials(**REMOTE), Session([("select", reply)]))
    for fetch in (True, False):
        with pytest.raises(DbtRuntimeError) as caught:
            connections_.execute("select 1", fetch=fetch)
        assert type(caught.value) is kind and caught.value.msg == message
        assert caught.value.__cause__ is error


def test_cancel():
    session = Session()
    connections_ = manager(credentials(**REMOTE), session)
    connections_.cancel(connections_.get_thread_connection())
    assert session.cancelled == 1
    with patch.object(session, "cancel", side_effect=pygoose.GooseError("gone")):
        connections_.cancel(connections_.get_thread_connection())


@pytest.mark.parametrize("command, count, expected", [
    ("select", "abc", -1), ("select", 3, -1), ("insert into t select", "abc", -1),
    ("insert into t select", True, -1), ("insert into t select", 3, 3),
])
def test_write_summary_requires_write_and_integer_counts(command, count, expected):
    row = (count, 0, 0, "x")
    cursor = connections.GooseDBCursor(Session([("select", (WRITE, [row]))]).cursor())
    cursor.execute(f"/* insert */ -- dbt\n{command} $1 as rows_written, 0 as files_written, "
                   "0 as bytes_written, 'x' as target", [count])
    assert cursor.rowcount == expected
    assert cursor.fetchall() == [row]


def test_variant_type_code():
    for code in ("goose.variant_json", "VARIANT"):
        assert GooseDBConnectionManager.data_type_code_to_name(code) == "VARIANT"
