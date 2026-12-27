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

"""What importing the package must and must not do."""

import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"


def run_python(code, **env):
    environment = {k: v for k, v in os.environ.items() if k != "GOOSE_LIB_PATH"}
    environment.update(env)
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code)],
                          capture_output=True, text=True, env=environment)


class ImportContractTest(unittest.TestCase):
    def test_import_does_not_load_the_remote_client(self):
        # The HTTP client, TLS and email are only needed for coordinator sessions.
        result = run_python("""
            import sys
            sys.path.insert(0, %r)
            import pygoose
            import pygoose.dbapi
            loaded = [m for m in ("http.client", "ssl", "email.parser") if m in sys.modules]
            print("loaded:" + ",".join(loaded))
            print("present:" + ",".join(sorted(n for n in ("Job", "dbapi", "read", "Flock") if hasattr(pygoose, n))))
            removed = ("Database", "RemoteSession", "DatabaseError", "read_parquet", "apilevel", "relation")
            print("removed:" + ",".join(sorted(n for n in removed if hasattr(pygoose, n))))
        """ % str(SRC))
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = result.stdout.strip().splitlines()
        self.assertEqual(lines[0], "loaded:")
        self.assertEqual(lines[1], "present:Flock,Job,dbapi,read")
        self.assertEqual(lines[2], "removed:")

    def test_unloadable_library_fails_at_import_with_the_path(self):
        missing = Path("/nonexistent/does-not-exist.so")
        result = run_python("""
            import sys
            sys.path.insert(0, %r)
            import pygoose
            print("imported")
        """ % str(SRC), GOOSE_LIB_PATH=str(missing))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does-not-exist.so", result.stderr)
        self.assertNotIn("imported", result.stdout)

    def test_import_without_any_library_is_allowed(self):
        # A remote-only install ships no native library and never loads one.
        # Copy the package somewhere outside the checkout so a cargo build under
        # target/ cannot satisfy the lookup: this must be the no-library path.
        with tempfile.TemporaryDirectory() as scratch:
            package = Path(scratch) / "pygoose"
            shutil.copytree(SRC / "pygoose", package)
            shutil.rmtree(package / "_lib", ignore_errors=True)
            result = run_python("""
                import sys
                sys.path.insert(0, %r)
                import pygoose
                assert isinstance(pygoose.__version__, str) and pygoose.__version__
                print("imported")
            """ % scratch)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("imported", result.stdout)


if __name__ == "__main__":
    unittest.main()
