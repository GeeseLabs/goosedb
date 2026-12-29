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

"""Exercise process-local Flock bindings with real loopback coordinator processes."""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[2]
if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(ROOT / "python" / "src"))

import pygoose
from pygoose import Flock, compute
from pygoose.flock import LocalFlock, LocalFlockBackend, NodeLimits


class BindingTest(unittest.TestCase):
    def test_unknown_names_and_incompatible_options_fail_before_compute(self):
        with self.assertRaisesRegex(pygoose.GooseError, "No compute binding"):
            pygoose.connect(flock="unknown")
        with self.assertRaises(ValueError):
            pygoose.connect("http://localhost", flock="analytics")
        with self.assertRaises(ValueError):
            pygoose.connect(flock="analytics", token="invalid")
        with self.assertRaises(ValueError):
            LocalFlock("invalid name")
        with self.assertRaises(ValueError):
            LocalFlock("analytics", workers=-1)

    def test_physical_resource_and_worker_arguments_are_validated(self):
        for threads, memory in [(0, "1GiB"), (True, "2GiB"), (1, "0"), (1, "infinite")]:
            with self.assertRaises(ValueError):
                NodeLimits(threads, memory)
        for kwargs in (
            dict(workers=-1),
            dict(workers=True),
            dict(idle_secs=-1),
            dict(profile=""),
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                Flock(**kwargs)
        with self.assertRaises(TypeError):
            pygoose.connect(size="small")
        with self.assertRaises(TypeError):
            Flock("demo", size="small")

    def test_provider_resolves_before_start_and_owns_one_incarnation(self):
        provider = Mock()
        provider.resolve.return_value = NodeLimits(8, "32GiB")
        provider.start.return_value.coordinator_id = "original"
        provider.start.return_value.workers = 2
        with Flock("demo", profile="medium", workers=2, provider=provider) as group:
            provider.resolve.assert_called_once_with(
                profile="medium",
                threads=None,
                memory_limit=None,
                workers=2,
            )
            self.assertEqual(group.describe().threads, 8)
            self.assertEqual(group.describe().memory_limit, "32GiB")
            self.assertEqual(group.describe().workers, 0)
            with self.assertRaises(pygoose.GooseError):
                group.attach("original")
            provider.start.assert_not_called()
            self.assertIs(group.acquire(), group.attach("original"))
            provider.start.assert_called_once_with(group.spec)
            self.assertEqual(group.describe().workers, 2)
        provider.start.return_value.close.assert_called_once_with()

    def test_controller_failure_releases_the_original_group_only_once(self):
        provider = Mock()
        provider.resolve.return_value = NodeLimits(1, "1GiB")
        pool = provider.start.return_value
        pool.is_running.side_effect = pygoose.GooseError("controller unavailable")
        with Flock("demo", threads=1, memory_limit="1GiB", provider=provider) as group:
            group.acquire()
            with self.assertRaisesRegex(pygoose.GooseError, "controller unavailable"):
                group.describe()
            self.assertEqual(group.describe().state, "Suspended")
            pool.close.assert_called_once_with()
        provider.start.assert_called_once_with(group.spec)
        pool.close.assert_called_once_with()

    def test_direct_routing_does_not_start_a_provider_on_invalid_input_or_resume(self):
        class Provider:
            def acquire(self):
                raise AssertionError("must not start")

            def attach(self, coordinator_id):
                raise pygoose.GooseError("no original")

        with pygoose.connect("flock://analytics", compute={"analytics": Provider()}) as db:
            self.assertFalse(hasattr(db, "execute"))
            with self.assertRaises(ValueError):
                db.sql("SELECT $1", [])
            with self.assertRaises(ValueError):
                db.sql("SELECT ?", [1])
            with self.assertRaises(ValueError):
                db.submit("  ")
            with self.assertRaises(ValueError):
                db.resume(True, coordinator_id="old")
            with self.assertRaisesRegex(pygoose.GooseError, "no original"):
                db.resume("job_1", coordinator_id="old")
        with self.assertRaisesRegex(pygoose.GooseError, "closed"):
            db.sql("SELECT 1")
        with self.assertRaises(ValueError):
            pygoose.connect("flock://analytics", flock="analytics")
        with self.assertRaisesRegex(pygoose.GooseError, "--node-size"):
            compute._ManagedCliFlock("nonexistent-flock").acquire()

    def test_managed_cli_flock_reports_read_only_posture(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            token_file = Path(tmp) / "reader.token"
            token_file.write_text("reader-secret\n", encoding="utf-8")
            record = {
                "endpoint": "http://127.0.0.1:18080",
                "reader_token_file": str(token_file),
                "coordinator_id": "coord-1",
            }
            with patch.object(compute, "_read_cli_flock_record", return_value=record):
                with pygoose.connect(flock="analytics") as db:
                    self.assertTrue(db.read_only)
                    with db.fork(read_only=False) as child:
                        self.assertTrue(child.read_only)
                opened = compute._ManagedCliFlock("analytics").acquire()
                self.assertTrue(opened.read_only)
                opened.close()


class LocalFlockTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        default = ROOT / "target" / "debug" / ("goose.exe" if os.name == "nt" else "goose")
        if not default.is_file() and not os.environ.get("GOOSE_BIN"):
            raise unittest.SkipTest("Build the goose CLI to exercise local Flocks")
        cls.binary = os.environ.get("GOOSE_BIN", default)

    def test_unnamed_group_can_be_shared_by_object_only(self):
        with Flock(threads=1, memory_limit="128MiB", provider=LocalFlockBackend(binary=self.binary)) as group:
            with self.assertRaisesRegex(pygoose.GooseError, "No compute binding"):
                pygoose.connect(flock=group.name)
            with pygoose.connect(flock=group) as db:
                self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
            self.assertEqual(group.describe().state, "Running")
        self.assertEqual(group.describe().state, "Closed")

    def test_local_capacity_profiles_and_read_only_connect(self):
        provider = LocalFlockBackend(binary=self.binary)
        available = compute.profiles(provider=provider)
        if "dev" in available:
            self.assertEqual(
                provider.resolve(profile="dev"),
                NodeLimits(2, "2GiB"),
            )
        with self.assertRaisesRegex(ValueError, "exceeds local capacity"):
            Flock(profile="large", workers=100000, provider=provider)
        with self.assertRaisesRegex(ValueError, "Unknown Flock profile"):
            Flock(profile="bad", provider=provider)
        with patch.dict(os.environ, GOOSE_BIN=str(self.binary)):
            with Flock(threads=1, memory_limit="256MiB") as pool:
                with pygoose.connect(flock=pool, read_only=True) as db:
                    self.assertTrue(db.read_only)
                    self.assertEqual(db.describe().workers, 0)
                    self.assertEqual(db.describe().state, "Suspended")
                    with self.assertRaisesRegex(pygoose.GooseError, "No compute binding"):
                        pygoose.connect(flock=db.name)
                    child = pool.connect(read_only=True)
                    self.assertTrue(child.read_only)
                    with self.assertRaisesRegex(pygoose.GooseError, "write_origin"):
                        child.submit("SELECT 1", write_origin="override")
                    with self.assertRaises(TypeError):
                        pool.connect(read_only="yes")
                    rw = pool.connect(read_only=False)
                    self.assertFalse(rw.read_only)
                    rw.close()
                    self.assertEqual(child.sql("SELECT 42").fetchone(), (42,))
                    self.assertEqual(db.describe().state, "Running")
                    self.assertEqual(db.describe().threads, 1)
                    self.assertEqual(db.describe().memory_limit, "256MiB")
                    with db.session() as other:
                        self.assertTrue(other.read_only)
                        self.assertEqual(other.describe(), child.describe())
                    self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
                    child.close()
            self.assertEqual(pool.describe().state, "Closed")

    def test_job_to_local_transfers_bounded_results_explicitly(self):
        with LocalFlock("analytics", binary=self.binary) as pool:
            with pygoose.connect(flock="analytics", read_only=True) as remote, pygoose.connect() as local:
                local.sql("CREATE TEMP TABLE labels AS SELECT 1 AS k, 'alpha' AS label UNION ALL SELECT 2, 'beta'")
                job = remote.submit("SELECT x AS k, x * 10 AS v FROM range(1, 4) t(x) ORDER BY x")
                with self.assertRaisesRegex(pygoose.GooseError, "max_rows"):
                    job.to_local(local, "remote_rows", max_rows=2)
                with self.assertRaisesRegex(pygoose.GooseError, "max_bytes"):
                    job.to_local(local, "remote_rows", max_bytes=1)
                with self.assertRaises(TypeError):
                    job.to_local(remote, "remote_rows")
                info = job.to_local(local, "remote_rows", max_rows=10, max_bytes=1 << 20)
                self.assertEqual(info["alias"], "remote_rows")
                self.assertEqual(info["rows"], 3)
                joined = local.sql(
                    "SELECT l.label, r.v FROM labels l JOIN remote_rows r ON l.k = r.k ORDER BY l.k"
                ).fetchall()
                self.assertEqual(joined, [("alpha", 10), ("beta", 20)])

    def test_workers_and_coordinator_get_the_same_physical_limits(self):
        provider = LocalFlockBackend(binary=self.binary, max_local_scan="4MiB")
        try:
            provider.resolve(threads=1, memory_limit="512MiB", workers=1)
        except ValueError as error:
            if "exceeds local capacity" in str(error):
                self.skipTest(str(error))
            raise
        with Flock("sized", threads=1, memory_limit="512MiB", workers=1, provider=provider) as pool:
            with patch("subprocess.Popen", wraps=subprocess.Popen) as launched:
                with pygoose.connect(flock=pool) as db:
                    job = db.submit("SELECT sum(x) FROM range(0, 2000000) t(x)")
                    self.assertEqual(job.result().fetchone(), (1999999000000,))
                    self.assertEqual((job.routing_mode, job.needed_workers), ("DistributedCluster", 1))
                commands = [call.args[0] for call in launched.call_args_list]
                self.assertEqual([args[1] for args in commands], ["serve", "worker"])
                for args in commands:
                    self.assertEqual(args[args.index("--threads") + 1], "1")
                    self.assertEqual(args[args.index("--memory-limit") + 1], "512MiB")
            with pygoose.connect(flock="sized") as another:
                self.assertEqual(another.describe().coordinator_id, job.reference["coordinator_id"])
                self.assertEqual(another.describe().workers, 1)

    def test_named_and_catalog_routes_share_one_read_only_coordinator(self):
        with tempfile.TemporaryDirectory() as tmp:
            workspace = Path(tmp) / "Goosefile"
            workspace.write_text('[catalogs.prod]\ntype="sample"\ndataset="tpch"', encoding="utf-8")
            with LocalFlock("analytics", binary=self.binary, workspace=workspace) as pool:
                with self.assertRaisesRegex(pygoose.GooseError, "already bound"):
                    with LocalFlock("analytics", binary=self.binary):
                        pass
                lake_url = "https://lake.example.com"
                bindings = {lake_url: pool}
                # An untrusted workspace cannot opt into a context-bound Flock by name.
                with pygoose.connect(workspace='[catalogs.prod]\ntype="remote"\nendpoint="https://analytics.example.com"', compute=bindings) as db:
                    with self.assertRaisesRegex(pygoose.GooseError, "Configure compute"):
                        db.sql("SELECT * FROM prod.region")
                self.assertEqual(pool.status().state, "Suspended")
                with pygoose.connect(workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{lake_url}"', compute=bindings) as db:
                    query = "SELECT count(*) FROM prod.region"
                    self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
                    self.assertIn(f'"{lake_url}"', db.sql("EXPLAIN PLACEMENT " + query).fetchone()[0])
                    with self.assertRaisesRegex(pygoose.GooseError, "no longer running"):
                        db.resume(lake_url, "job_1", coordinator_id="old")
                    self.assertEqual(pool.status().state, "Suspended")
                    job = db.submit(query)
                    self.assertEqual(job.result().fetchall(), [(5,)])
                    ref = job.reference
                with pygoose.connect("flock://analytics") as direct:
                    self.assertEqual(direct.resume(**ref).preview().fetchall(), [(5,)])
                    self.assertEqual(direct.sql("SELECT $1 + 1", [41]).fetchone(), (42,))
                    with self.assertRaisesRegex(pygoose.GooseError, "403"):
                        direct.submit("DROP TABLE prod.region")
                    self.assertEqual(pool.status().coordinator_id, ref["coordinator_id"])
                    with self.assertRaisesRegex(pygoose.GooseError, "403"):
                        pool.acquire()._cluster_snapshot()
                self.assertEqual(pool.status().state, "Running")
            self.assertEqual(pool.status().state, "Closed")
            with self.assertRaisesRegex(pygoose.GooseError, "No compute binding"):
                pygoose.connect(flock="analytics")

    def test_concurrent_cold_queries_share_a_single_pool(self):
        barrier = Barrier(4)
        with LocalFlock("analytics", binary=self.binary) as pool:
            def run(k):
                with pygoose.connect("flock://analytics", compute={"analytics": pool}) as db:
                    barrier.wait(5)
                    job = db.submit("SELECT $1", [k])
                    self.assertEqual(job.result().fetchone(), (k,))
                    return job.reference["coordinator_id"]

            with ThreadPoolExecutor(4) as threads:
                ids = set(threads.map(run, range(4)))
            self.assertEqual(ids, {pool.status().coordinator_id})

    def test_worker_and_coordinator_idle_exit_invalidates_references(self):
        with LocalFlock("analytics", binary=self.binary, idle_secs=1, workers=2,
                        max_local_scan="4MiB") as pool, pygoose.connect(flock="analytics") as db:
            job = db.submit("SELECT sum(x) FROM range(0, 34000000) t(x)")
            job.wait(30)
            self.assertEqual(job.result().fetchone(), (577999983000000,))
            self.assertEqual((job.routing_mode, job.needed_workers), ("DistributedCluster", 2))
            ref = job.reference
            deadline = time.monotonic() + 20
            while pool.status().state == "Running" and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertEqual(pool.status().state, "Suspended")
            self.assertEqual(pool.status().workers, 0)
            for awake in (False, True):
                if awake:
                    self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
                    self.assertNotEqual(pool.status().coordinator_id, ref["coordinator_id"])
                status = pool.status()
                with self.assertRaisesRegex(pygoose.GooseError, "no longer running"):
                    db.resume(**ref)
                self.assertEqual(pool.status(), status)

    def test_startup_failure_does_not_publish_a_session(self):
        with LocalFlock("analytics", binary=self.binary) as pool, pygoose.connect(flock="analytics") as db:
            with patch("pygoose.flock._launch", side_effect=OSError("test failure")):
                with self.assertRaisesRegex(OSError, "test failure"):
                    db.sql("SELECT 1")
            self.assertEqual(pool.status().state, "Suspended")
            self.assertEqual(db.sql("SELECT 2").fetchone(), (2,))

    def test_python_connect_joins_cli_managed_local_flock(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, GOOSE_FLOCK_DIR=tmp)
            started = subprocess.run(
                [
                    self.binary,
                    "flock",
                    "up",
                    "cli-shared",
                    "--threads",
                    "1",
                    "--memory-limit",
                    "128MiB",
                    "--idle-exit",
                    "30s",
                    "--format",
                    "json",
                ],
                env=env,
                capture_output=True,
                text=True,
                check=True,
            )
            info = json.loads(started.stdout)
            try:
                with patch.dict(os.environ, {"GOOSE_FLOCK_DIR": tmp}):
                    with pygoose.connect(flock="cli-shared", read_only=True) as db:
                        job = db.submit("SELECT sum(x) AS total FROM range(0, 10) t(x)")
                        self.assertEqual(job.result().fetchone(), (45,))
                        self.assertEqual(job.reference["coordinator_id"], info["coordinator_id"])
                        with self.assertRaisesRegex(pygoose.GooseError, "409"):
                            db.resume(job.job_id, coordinator_id="wrong-coordinator")
            finally:
                subprocess.run(
                    [self.binary, "flock", "down", "cli-shared", "--format", "json"],
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                )
