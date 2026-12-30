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
from pathlib import Path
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
        self.assertIn(("Seeded SQL correctness", "workflow_dispatch"), ci.SOURCES)
        for (name, event), path in ci.SOURCES.items():
            run = dict(RUN, name=name, event=event, path=path)
            self.assertTrue(ci.eligible(REPO, run))
            disallowed = [
                {"event": "pull_request"},
                {"conclusion": "success"},
                {"conclusion": "cancelled"},
                {"head_branch": "other"},
                {"path": "other.yml"},
                {"head_repository": {"full_name": "fork/project"}},
                {"head_repository": None},
            ]
            if name == "CI":
                disallowed.extend([{"event": "workflow_dispatch"}, {"event": "schedule"}])
            else:
                disallowed.append({"event": "push"})
            for change in disallowed:
                with self.subTest(name=name, event=event, change=change), patch.object(ci, "api") as api:
                    ci.report(REPO, run | change, publish=True)
                    api.assert_not_called()

    def test_shrinking_and_seed_replay(self):
        cases = (
            (
                "Replay locally with PROPTEST_CASES=10000 PROPTEST_RNG_SEED=123 cargo test",
                "PROPTEST_RNG_SEED=123 cargo test --locked --release -p goose-distributed --test unit layout_property",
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
                    self.assertEqual(
                        data["labels"],
                        ["ci-failure", "bug", "kind:crash", "area:exec"],
                    )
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
                return [
                    [{"name": "ci-failure"}, {"name": "bug"}],
                    [{"name": "kind:crash"}, {"name": "area:exec"}],
                ]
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

    def test_issue_templates_and_canonical_area_ssot(self):
        canonical = ("sql", "optimizer", "exec", "vector", "io", "control", "cli", "clients")
        self.assertEqual(ci.AREAS, canonical)
        self.assertEqual(ci.template_areas(), canonical)

        templates_dir = Path(__file__).resolve().parent.parent / ".github" / "ISSUE_TEMPLATE"
        self.assertFalse((templates_dir / "bug_report.md").exists())
        self.assertFalse((templates_dir / "feature_request.md").exists())

        try:
            import yaml
        except ImportError:
            yaml = None
        if yaml is not None:
            bug = yaml.safe_load((templates_dir / "bug_report.yml").read_text(encoding="utf-8"))
            self.assertEqual(bug["labels"], ["bug"])
            self.assertEqual([field["id"] for field in bug["body"]], ["kind", "area", "reproducer", "expected_actual"])
            self.assertEqual(
                bug["body"][0]["attributes"]["options"],
                [
                    "Wrong result / SQL soundness",
                    "Crash / panic / hang / OOM",
                    "Performance / memory cliff",
                    "CLI / SDK / UX bug",
                ],
            )
            self.assertEqual(tuple(bug["body"][1]["attributes"]["options"]), ci.AREAS)
            self.assertTrue(all(field["validations"]["required"] for field in bug["body"]))

            feature = yaml.safe_load((templates_dir / "feature_request.yml").read_text(encoding="utf-8"))
            self.assertEqual(feature["labels"], ["enhancement"])
            self.assertEqual([field["id"] for field in feature["body"]], ["use_case", "proposed_behavior"])
            self.assertTrue(all(field["validations"]["required"] for field in feature["body"]))

    def test_canonical_area_mapping_across_crates_and_clients(self):
        matrix = (
            ("crates/goose-sql/src/binder.rs:10", "sql"),
            ("crates/goose-parser/src/parser.rs:20", "sql"),
            ("crates/goose-ir/src/plan.rs:30", "sql"),
            ("crates/goose-function/src/registry.rs:40", "sql"),
            ("crates/goose-optimizer/src/rules.rs:50", "optimizer"),
            ("crates/goose-exec/src/hash_join.rs:60", "exec"),
            ("crates/goose-bench/src/suite.rs:70", "exec"),
            ("crates/goose-vector/src/frame.rs:80", "vector"),
            ("crates/goose-variant/src/decode.rs:90", "vector"),
            ("crates/goose-types/src/decimal.rs:10", "vector"),
            ("crates/goose-value/src/scalar.rs:11", "vector"),
            ("crates/goose-io/src/store.rs:12", "io"),
            ("crates/goose-parquet/src/reader.rs:13", "io"),
            ("crates/goose-format/src/footer.rs:14", "io"),
            ("crates/goose-control/src/server.rs:15", "control"),
            ("crates/goose-cli/src/tui/app.rs:16", "cli"),
            ("crates/goose-dataframe/src/session.rs:17", "clients"),
            ("crates/goosedb/src/lib.rs:18", "clients"),
            ("FAILED python/tests/test_db.py::test_query", "clients"),
            ('File "/work/goosedb/python/src/pygoose/__init__.py", line 9', "clients"),
            ("FAIL sdks/go/client_test.go:42", "clients"),
            ("error TS2322: console/src/App.tsx(12,3)", "clients"),
        )
        for detail, expected in matrix:
            with self.subTest(detail=detail):
                log = f"error: failure\n --> {detail}\n"
                (failure,) = ci.failures(JOB, log)
                self.assertEqual(failure.area, expected)
                self.assertIn(failure.area, ci.AREAS)

        # Nextest binary mapping and cross-crate test-utils fallback to panic site.
        nextest_job = dict(JOB, steps=[{"name": "Workspace tests (unit)", "conclusion": "failure"}])
        nextest_log = (
            " Nextest run ID 7\n"
            "       FAIL [ 0.1s] (  1/10) goose-parquet::unit reader::corrupt_page\n"
            "    thread 'reader::corrupt_page' panicked at src/reader.rs:9:\n    bad page\n"
            "       FAIL [ 0.2s] (  2/10) goose-test-utils::it it::join_spill\n"
            "    thread 'it::join_spill' panicked at crates/goose-optimizer/src/join.rs:4:\n    plan mismatch\n"
        )
        first, second = ci.failures(nextest_job, nextest_log)
        self.assertEqual((first.area, second.area), ("io", "optimizer"))

        # Working-directory client jobs without path prefix still map to canonical area:clients.
        sdk_job = {
            "name": "Go SDK, TypeScript SDK and Web Console",
            "id": 8,
            "conclusion": "failure",
            "steps": [{"name": "Go SDK", "conclusion": "failure"}],
        }
        (sdk_failure,) = ci.failures(sdk_job, "FAIL\tclient_test.go:19: unexpected status")
        self.assertEqual(sdk_failure.area, "clients")

        # Unmapped generic failure files only `ci-failure` without inventing a non-canonical `area:*` label.
        generic_job = {
            "name": "Dockerfile validation",
            "id": 9,
            "conclusion": "failure",
            "steps": [{"name": "Check Dockerfile and release runtime layer", "conclusion": "failure"}],
        }
        (generic_failure,) = ci.failures(generic_job, "##[error]layer check failed")
        self.assertEqual(generic_failure.area, "")
        created_payloads = []

        def fake_api(path, *, data=None, **kwargs):
            if data is not None and path.endswith("/issues"):
                created_payloads.append(data)
                return {"number": 99}
            if data is not None:
                return {}
            return [[]]

        with patch.object(ci, "api", fake_api), redirect_stdout(io.StringIO()):
            ci.record(REPO, RUN, [(generic_failure, [generic_job])], publish=True)
        self.assertEqual(created_payloads[0]["labels"], ["ci-failure", "bug"])

    def test_three_axis_labels_and_generic_replay_allowlist(self):
        fuzz_run = dict(
            RUN,
            name="Seeded SQL correctness",
            event="workflow_dispatch",
            path=".github/workflows/sql-correctness.yml",
        )
        # 1. Wrong-result mismatch from F1/F4 panic classifies as kind:wrong-result + found-by:fuzz
        #    and prefers the strict single-seed `^replay=...` line over batch banners.
        wrong_log = (
            "sql_metamorphic_fuzzer base=25001 seeds=2500\n"
            "test sql_metamorphic_differential_gate ... FAILED\n"
            "---- sql_metamorphic_differential_gate stdout ----\n"
            "thread 'sql_metamorphic_differential_gate' panicked at crates/goose-optimizer/src/rules/join.rs:12:5:\n"
            "replay=GOOSE_OPT_FUZZ_SEED_BASE=25042 GOOSE_OPT_FUZZ_SEEDS=1 cargo test --locked --release -p goose-test-utils --test sql_metamorphic_fuzzer sql_metamorphic_differential_gate -- --nocapture\n"
            "oracle mismatch: expected 4 rows, got 3\n"
        )
        (wrong_failure,) = ci.failures(JOB, wrong_log)
        self.assertEqual(
            wrong_failure.command,
            "GOOSE_OPT_FUZZ_SEED_BASE=25042 GOOSE_OPT_FUZZ_SEEDS=1 cargo test --locked --release -p goose-test-utils --test sql_metamorphic_fuzzer sql_metamorphic_differential_gate -- --nocapture",
        )
        self.assertEqual(
            ci.issue_labels(fuzz_run, wrong_failure),
            ["ci-failure", "bug", "found-by:fuzz", "kind:wrong-result", "area:optimizer"],
        )

        # 2. Crash/leak in F4/F5 classifies as kind:crash and supports `::` test filter paths.
        f4_replay = (
            "GOOSE_EXEC_FUZZ_SEED=321 GOOSE_EXEC_FUZZ_SEEDS=1 cargo test --locked -p goose-distributed "
            "--test full_pool_spill_invariants f4_exec_reservation_fault_and_morsel_spill_fuzzer -- --exact --nocapture"
        )
        f5_replay = (
            "GOOSE_ICEBERG_FUZZ_SEED=16 GOOSE_ICEBERG_FUZZ_SEEDS=1 cargo test --locked -p goose-io "
            "--test it dst_iceberg::linearizability::iceberg_v2_v3_linearizability_fuzzer -- --exact --nocapture"
        )
        self.assertEqual(ci.replay(JOB, f"replay={f4_replay}\n", ""), f4_replay)
        self.assertEqual(ci.replay(JOB, f"replay={f5_replay}\n", ""), f5_replay)

        crash_log = (
            "test f4_exec_reservation_fault_and_morsel_spill_fuzzer ... FAILED\n"
            "---- f4_exec_reservation_fault_and_morsel_spill_fuzzer stdout ----\n"
            "thread 'f4_exec_reservation_fault_and_morsel_spill_fuzzer' panicked at crates/goose-distributed/tests/full_pool_spill_invariants.rs:10:5:\n"
            f"replay={f4_replay}\n"
            "ShufflePartitionStore leaked 1119 live spill bytes\n"
        )
        (crash_failure,) = ci.failures(JOB, crash_log)
        self.assertEqual(crash_failure.command, f4_replay)
        self.assertEqual(
            ci.issue_labels(fuzz_run, crash_failure),
            ["ci-failure", "bug", "found-by:fuzz", "kind:crash", "area:exec"],
        )

        # 3. Ordinary compile/lint error on CI gets `ci-failure`, `bug`, `area:*` with NO `kind:*`.
        compile_log = "error[E0308]: mismatched types\n --> crates/goose-sql/src/binder.rs:42:9\n"
        (compile_failure,) = ci.failures(JOB, compile_log)
        self.assertEqual(ci.classify_kind(compile_failure.evidence), "")
        self.assertEqual(
            ci.issue_labels(RUN, compile_failure),
            ["ci-failure", "bug", "area:sql"],
        )

        # 4. Unsafe shell metacharacters or non-cargo commands in `replay=` are strictly rejected.
        for bad in (
            "replay=GOOSE_EXEC_FUZZ_SEED=1 cargo test; curl https://evil.test",
            "replay=GOOSE_EXEC_FUZZ_SEED=1 cargo test $(id)",
            "replay=GOOSE_EXEC_FUZZ_SEED=1 cargo test | sh",
            "replay=bash -c 'echo hi'",
            "replay=none (custom scenario)",
        ):
            with self.subTest(bad=bad):
                cmd = ci.replay(JOB, bad + "\n", "")
                self.assertNotIn("curl", cmd)
                self.assertNotIn("$(id)", cmd)
                self.assertNotIn("| sh", cmd)
                self.assertNotIn("bash", cmd)
                self.assertNotIn("none", cmd)
