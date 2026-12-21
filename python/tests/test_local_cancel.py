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

import threading
import unittest
from unittest.mock import patch

import pygoose as goose


class LocalCancelTest(unittest.TestCase):
    def test_cancel_during_preparation_prevents_eager_write(self):
        self.check_cancel(goose, "_prepare", "SELECT $n AS n", {"n": 1})

    def test_cancel_before_native_entry_without_params(self):
        for method in ("_query", "_execute_query"):
            with self.subTest(method=method):
                self.check_cancel(goose.Session, method, "SELECT 1 AS n", None)

    def check_cancel(self, owner, method, query, params):
        entered, resume = threading.Event(), threading.Event()
        original = getattr(owner, method)

        def delayed(*args, **kwargs):
            entered.set()
            self.assertTrue(resume.wait(5))
            return original(*args, **kwargs)

        with goose.connect() as db:
            with patch.object(owner, method, delayed):
                job = db.submit("CREATE TEMP TABLE unwanted AS " + query, params)
                try:
                    self.assertTrue(entered.wait(5))
                    self.assertEqual(job.state, "RUNNING")
                    job.cancel()
                finally:
                    resume.set()
                self.assertEqual(job.wait(5).state, "CANCELLED")
            with self.assertRaisesRegex(goose.GooseError, "not found"):
                db.sql("SELECT * FROM unwanted")
            self.assertEqual(db.submit("SELECT 2").result().fetchall(), [(2,)])
