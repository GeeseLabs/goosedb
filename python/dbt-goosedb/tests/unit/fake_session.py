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

"""A pygoose session that records SQL and replays canned results."""

from types import SimpleNamespace

from pygoose.dbapi import Cursor

WRITE = (("rows_written", "l"), ("files_written", "l"), ("bytes_written", "l"), ("target", "u"))


class Result:
    def __init__(self, columns, rows):
        self.schema = [SimpleNamespace(name=n, format=f, nullable=True) for n, f in columns]
        self.rows = rows

    def __iter__(self):
        for row in self.rows:
            if isinstance(row, Exception):
                raise row
            yield row


class Session:
    def __init__(self, replies=()):
        # Pairs of an SQL fragment and an exception or (columns, rows).
        self.replies = list(replies)
        self.statements = []
        self.cancelled = self.closed = 0

    def sql(self, sql, params=None):
        sql = " ".join(sql.split())
        self.statements.append(sql)
        for fragment, reply in self.replies:
            if fragment in sql.lower():
                if isinstance(reply, Exception):
                    raise reply
                return Result(*reply)
        return Result([("status", "u")], [("done",)])

    def cursor(self):
        return Cursor(self)

    def session(self):
        return self

    fork = session

    def cancel(self):
        self.cancelled += 1

    def close(self):
        self.closed += 1
