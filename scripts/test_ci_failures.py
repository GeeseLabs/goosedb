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

import io
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from scripts import ci_failures as ci

REPO = "owner/project"
RUN = {
    "conclusion": "failure",
    "head_branch": "main",
    "head_repository": {"full_name": REPO},
    "name": "CI",
    "path": ".github/workflows/ci.yml",
    "event": "push",
    "id": 42,
    "head_sha": "a" * 40,
    "run_attempt": 2,
}
JOB = {
    "name": "test (ubuntu-24.04, stable)",
    "id": 1,
    "conclusion": "failure",
    "steps": [{"name": "Unit tests", "conclusion": "failure"}],
}
LOG = """2026-12-26T00:00:00.000Z test unit::sample ... FAILED
---- unit::sample stdout ----
thread 'unit::sample' (12) panicked at crates/goose-exec/tests/unit.rs:7:3:
unexpected result
stack backtrace:
   0: engine::sample
"""


class Reports(unittest.TestCase):
    def test_source_and_outcome_matrix(self):
        for (name, event), path in ci.SOURCES.items():
            run = dict(RUN, name=name, event=event, path=path)
            self.assertTrue(ci.eligible(REPO, run))
            for change in (
                {"event": "pull_request"},
                {"event": "workflow_dispatch"},
                {"event": "schedule" if event == "push" else "push"},
                {"conclusion": "success"},
                {"conclusion": "cancelled"},
                {"head_branch": "other"},
                {"path": "other.yml"},
                {"head_repository": {"full_name": "fork/project"}},
                {"head_repository": None},
            ):
                with self.subTest(change=change), patch.object(ci, "api") as api:
                    ci.report(REPO, run | change, publish=True)
                    api.assert_not_called()

    def test_shrinking_and_seed_replay(self):
        cases = (
            (
                "Replay locally with PROPTEST_CASES=10000 PROPTEST_RNG_SEED=123 cargo test",
                "PROPTEST_RNG_SEED=123 cargo test --locked --release -p goose-exec --test unit layout_property",
            ),
            (
                (
                    "optimizer_shapes direction=joins start=300 cases=90\n"
                    "  GOOSE_SQL_SEARCH_CPU_MS: 5000\n  GOOSE_SQL_TEST_SEED: 300"
                ),
                (
                    "GOOSE_SQL_TEST_SEED=300 cargo test --locked --release -p goose-test-utils --test optimizer_shapes "
                    "compare_random_and_coverage -- --ignored --nocapture"
                ),
            ),
            (
                "seeded_sql direction=seeded_sql start=800 cases=25",
                "GOOSE_SQL_DIRECTION=seeded_sql GOOSE_SQL_TEST_SEED=800 GOOSE_SQL_TEST_CASES=25",
            ),
            (
                "optimizer_shapes direction=aggregate_window start=0 cases=50",
                "GOOSE_SQL_DIRECTION=aggregate_window GOOSE_SQL_TEST_SEED=0 GOOSE_SQL_TEST_CASES=50",
            ),
            (
                "replay=GOOSE_DST_SEED=71 GOOSE_DST_SCENARIO=memory_pressure cargo run",
                "GOOSE_DST_SEED=71 GOOSE_DST_SCENARIO=memory_pressure cargo run",
            ),
        )
        for prefix, expected in cases:
            with self.subTest(prefix=prefix):
                log = prefix + "\n" + LOG + LOG.split("stdout ----")[1] * 207
                log += "minimal failing input: workers = 2\nsuccesses: 2"
                (result,) = ci.failures(JOB, log)
                self.assertIn(expected, result.command)
                self.assertIn("workers = 2", result.evidence)
                self.assertEqual(result.evidence.count("stack backtrace:"), 1)
                self.assertEqual(result.area, "exec")

    def test_nextest_failures_and_summary(self):
        job = dict(JOB, steps=[{"name": "Workspace tests (unit, behavior)", "conclusion": "failure"}])
        first = "       FAIL [ 0.2s] (   1/5213) goose-io::unit unit::reader\n"
        second = "    TIMEOUT [60.0s] (  32/5213) goose-exec::it join::sample\n"
        log = " Nextest run ID 42\n" + first + "    thread 'unit::reader' panicked at src/a.rs:2:\n    oops\n"
        log += "        PASS [ 0.1s] (   2/5213) goose-io::unit not_related\n"
        a, b = ci.failures(job, log + second + "Summary\n" + first + second)
        self.assertNotIn("not_related", a.evidence)
        self.assertEqual((a.area, b.area), ("io", "exec"))
        self.assertIn("oops", a.evidence)
        self.assertIn("TIMEOUT", b.evidence)
        self.assertIn("cargo nextest run", a.command)
        self.assertTrue(a.command.endswith("-- unit::reader"))

    def test_concurrent_sweep_and_rotating_soak(self):
        log = """goose-sweep[joins] optimizer_shapes direction=joins start=1 cases=12500
goose-sweep[fallible] optimizer_shapes direction=fallible start=1 cases=12500
goose-sweep[joins] test result: ok. 2 passed
goose-sweep[fallible] thread 'case' panicked at test.rs:1:
goose-sweep[fallible] error at seed 3
goose-sweep[fallible] test case ... FAILED"""
        (failure,) = ci.failures(JOB, log)
        self.assertIn("GOOSE_SQL_DIRECTION=fallible", failure.command)
        self.assertIn("error at seed 3", failure.evidence)
        replay = ci.replay(JOB, "sql_metamorphic_fuzzer base=25001 seeds=2500", "")
        self.assertIn("GOOSE_OPT_FUZZ_SEED_BASE=25001 GOOSE_OPT_FUZZ_SEEDS=2500", replay)

    def test_diagnostics_and_log_boundaries(self):
        for msg in (
            "ld: write() failed, errno=28",
            "No space left on device",
            "The operation was canceled.",
            "The runner has received a shutdown signal",
        ):
            self.assertFalse(list(ci.failures(JOB, "##[error]" + msg)))
        log = (
            "\x1b[31merror[E0425]: missing field\x1b[0m\n --> crates\\goose-io\\src\\test.rs:1\n"
            "Authorization: Bearer value\nhttps://example.test?signature=value\n"
            "```\n@team <!-- goose-ci-run:1:1 -->\n" + "x" * 20000
        )
        (failure,) = ci.failures(JOB, log)
        body = ci.describe(REPO, RUN, failure, [JOB])
        self.assertEqual(failure.area, "io")
        self.assertIn("error[E0425]", body)
        self.assertLess(len(body), 4000)
        for text in ("value", "\x1b", "@team", "<!-- goose-ci-run:1:1"):
            self.assertNotIn(text, body)
        self.assertEqual(body.count("```"), 4)
        self.assertNotIn(
            "touch",
            ci.replay(JOB, "replay=GOOSE_DST_SEED=3 GOOSE_DST_SCENARIO=x;touch file", ""),
        )

    def test_multiple_failures_keep_separate_evidence(self):
        other = LOG.replace("sample", "second").replace("goose-exec", "goose-io")
        first, second = ci.failures(JOB, LOG + other + "minimal failing input: id = 2")
        self.assertNotEqual(first.marker, second.marker)
        self.assertNotIn("id = 2", first.evidence)
        self.assertIn("id = 2", second.evidence)
        self.assertEqual(second.area, "io")
        for msg in ("No space left on device", "ld: warning\n" * 1000 + "ld: write() failed, errno=28"):
            (only,) = ci.failures(JOB, LOG + other.replace("unexpected result", msg))
            self.assertEqual(first.marker, only.marker)

    def test_each_failed_layer_uses_its_own_output(self):
        steps = [
            {
                "name": name,
                "conclusion": "failure",
                "started_at": f"2026-01-01T00:0{i}:01Z",
                "completed_at": f"2026-01-01T00:0{i}:59Z",
            }
            for i, name in enumerate(("Unit tests", "Behavior tests"))
        ]
        log = "2026-01-01T00:00:00.123Z error: previous successful step\n"
        for i in range(2):
            log += f"2026-01-01T00:0{i}:05.123Z test case_{i} ... FAILED\n"
        a, b = ci.from_steps(JOB, steps, log)
        self.assertEqual(a.command, "cargo x test --layer unit -- case_0")
        self.assertEqual(b.command, "cargo x test --layer behavior -- case_1")

    def test_unreadable_job_does_not_hide_other_failures(self):
        pages = [{"jobs": [JOB, dict(JOB, id=99)]}]
        responses = [pages, ci.subprocess.TimeoutExpired("gh", 90), LOG]
        with (
            patch.object(ci, "api", side_effect=responses),
            patch.object(ci, "record") as record,
            self.assertRaisesRegex(SystemExit, r"jobs \[1\]"),
        ):
            ci.report(REPO, RUN, publish=True)
        ((failure, jobs),) = record.call_args.args[2]
        self.assertEqual(failure.title, "unit::sample")
        self.assertEqual([j["id"] for j in jobs], [99])

    def test_paginated_jobs_create_update_and_retry(self):
        issues, comments, writes = [], [], []
        pages = [
            {
                "jobs": [
                    JOB,
                    dict(JOB, name="required"),
                    dict(JOB, id=3, conclusion="cancelled"),
                ]
            },
            {"jobs": [dict(JOB, id=2), dict(JOB, id=4, steps=[])]},
        ]

        def fake(path, *, data=None, raw=False, method="POST", **options):
            if data is not None:
                writes.append((method, path))
                if path.endswith("/issues"):
                    self.assertEqual(data["labels"], ["ci-failure", "area:exec"])
                    issues.append(dict(data, number=11, comments=0, state="open"))
                    return issues[0]
                if method == "PATCH":
                    issues[0].update(data)
                if path.endswith("/comments"):
                    comments.append(dict(data, user={"login": "github-actions[bot]"}))
                    issues[0]["comments"] += 1
                return {}
            if raw:
                self.assertRegex(path, r"/jobs/[12]/logs$")
                return LOG
            self.assertTrue(options["pages"])
            if "/attempts/" in path:
                self.assertIn("per_page=100", path)
                return pages
            if "/issues?" in path:
                return [[{"pull_request": {}}], issues]
            if "/labels?" in path:
                return [[{"name": "ci-failure"}], [{"name": "area:exec"}]]
            if "/comments?" in path:
                return [[], comments]
            self.fail(path)

        with patch.object(ci, "api", fake), redirect_stdout(io.StringIO()):
            ci.report(REPO, RUN)
            self.assertFalse(writes)
            ci.report(REPO, RUN, publish=True)
            self.assertEqual(len(issues), 1)
            for job in ("job/1", "job/2"):
                self.assertIn(job, issues[0]["body"])
            issues[0].update(state="closed", state_reason="completed")
            ci.report(REPO, RUN, publish=True)
            self.assertEqual(issues[0]["state"], "closed")
            for _ in range(2):
                ci.report(REPO, dict(RUN, run_attempt=3), publish=True)
            self.assertEqual(issues[0]["state"], "open")
            self.assertEqual(len(comments), 1)
            self.assertEqual(len(writes), 3)
