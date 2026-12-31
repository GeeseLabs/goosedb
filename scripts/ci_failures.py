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

"""Report failed main builds and scheduled SQL checks. Local replays are read-only."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

SOURCES = {
    ("CI", "push"): ".github/workflows/ci.yml",
    ("Seeded SQL correctness", "schedule"): ".github/workflows/sql-correctness.yml",
    ("Seeded SQL correctness", "workflow_dispatch"): ".github/workflows/sql-correctness.yml",
}
LABEL_COLORS = {
    "ci-failure": "B60205",
    "bug": "d73a4a",
    "found-by:fuzz": "5319E7",
    "kind:wrong-result": "B60205",
    "kind:crash": "D93F0B",
}
WRONG_RESULT = re.compile(
    r"(?:result|row count|sorted row|data|oracle|differential|fixpoint|metamorphic|"
    r"equivalence|projection|pruning|plan|schema|value|output|checksum|cardinality)\s+mismatch|"
    r"assertion `left == right` failed|"
    r"non-fixpoint|oracle disagreement|diverged from|wrong result",
    re.IGNORECASE,
)
CRASH = re.compile(
    r"panicked at |\b(?:SIG[A-Z0-9]+|ABORT|TIMEOUT|EXEC FAIL)\b|"
    r"stack overflow|fatal runtime error|leaked \d+ |orphan spill files|"
    r"memory pool leaked|live spill bytes|segmentation fault",
    re.IGNORECASE,
)
REPLAY_LINE = re.compile(
    r"^replay=((?:(?:[A-Z][A-Z0-9_]*=[A-Za-z0-9_.-]+) +)*"
    r"cargo (?:test|run)(?: +(?:--|--?[A-Za-z0-9_-]+|[A-Za-z0-9_.:-]+))*)$",
    re.MULTILINE,
)
INFRA = re.compile(
    r"no space left on device|disk quota exceeded|ld: write\(\) failed, errno=28|"
    r"lost communication with the server|runner (?:has )?received a shutdown signal|"
    r"was not acquired by runner|operation was cancel+ed|capacity constraints|"
    r"failed to download action|failed to fetch .* from network|"
    r"temporary failure in name resolution|the hosted runner .* (?:lost|disconnected)",
    re.IGNORECASE,
)
PANIC = re.compile(r"^thread '([^'\n]+)'(?: \(\d+\))? panicked at (.+)$", re.MULTILINE)
FAILED = re.compile(r"^test (.+?) \.\.\. FAILED$", re.MULTILINE)
BUG_REPORT_TEMPLATE = (
    Path(__file__).resolve().parent.parent / ".github" / "ISSUE_TEMPLATE" / "bug_report.yml"
)
AREA_RULES = {
    "sql": r"crates/goose-(?:sql|parser|ir|function)/",
    "optimizer": r"crates/goose-optimizer/",
    "exec": r"crates/goose-(?:exec|distributed|bench|common)/",
    "vector": r"crates/goose-(?:vector|variant|types|value)/",
    "io": r"crates/goose-(?:io|lakehouse|parquet|format|sample|test-s3)/",
    "control": r"crates/goose-control/",
    "cli": r"crates/goose-cli/",
    "clients": r"(?:crates/(?:goose-dataframe|goosedb)|(?:^|[\s\"'`(/])(?:python|sdks|console))/",
}
AREAS = tuple(AREA_RULES)
AREA = re.compile("|".join(f"(?P<{area}>{pattern})" for area, pattern in AREA_RULES.items()))
JOB_AREA = re.compile(
    r"(?P<clients>\b(?:Go SDK|TypeScript SDK|Web Console|Python (?:wheel|install gate)|pygoose)\b)|"
    r"(?P<cli>\bStatic musl CLI\b)|"
    r"(?P<optimizer>\b(?:optimizer_shapes|sql_metamorphic_fuzzer|constraint_prop_differential|optimizer (?:soak|search))\b)|"
    r"(?P<sql>\b(?:seeded_sql|sql_logic|primitives_differential_oracle|universal_func_registry)\b)|"
    r"(?P<io>\b(?:fuzz_smoke|parquet_layout_pushdown|dst_iceberg|goose_db_corrupt_adversarial)\b)|"
    r"(?P<exec>\b(?:goose-dst|simulation|layout_property|layout properties|full_pool_spill_invariants|f4_exec|distributed_parity_tests)\b)",
    re.IGNORECASE,
)


def template_areas(path: Path = BUG_REPORT_TEMPLATE) -> tuple[str, ...]:
    in_area = False
    in_options = False
    options: list[str] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("- type:") and in_area:
            break
        if stripped == "id: area":
            in_area = True
        elif in_area and stripped == "options:":
            in_options = True
        elif in_area and in_options:
            if stripped.startswith("- "):
                options.append(stripped[2:].strip().strip("\"'"))
            else:
                break
    return tuple(options)


if BUG_REPORT_TEMPLATE.is_file() and template_areas() != AREAS:
    raise RuntimeError(f"{BUG_REPORT_TEMPLATE} area options must match AREAS {AREAS}")


def classify_area(*texts: str, context: str = "") -> str:
    for text in texts:
        match = AREA.search(text.replace("\\", "/"))
        if match and match.lastgroup:
            return match.lastgroup
    if context:
        match = JOB_AREA.search(context)
        if match and match.lastgroup:
            return match.lastgroup
    return ""
SECRET = re.compile(
    r"authorization\s*[:=]|(?:token|password|secret|api[_-]?key|credential)\S*\s*[:=]|"
    r"bearer\s|gh[pousr]_|github_pat_|AKIA[A-Z0-9]{16}|-----BEGIN .*PRIVATE KEY|"
    r"://\S*[?@]|::(?:add-mask|set-output)::",
    re.IGNORECASE,
)


def eligible(repo, run):
    return (
        run["conclusion"] == "failure"
        and run["head_branch"] == "main"
        and (run.get("head_repository") or {}).get("full_name") == repo
        and (run["name"], run["event"]) in SOURCES
        and SOURCES[run["name"], run["event"]] == run["path"]
    )


def clean(text):
    text = re.sub(
        r"\x1b\[[0-9;]*[A-Za-z]|^\d{4}-\d\d-\d\dT[\d:.]+Z ",
        "",
        text,
        flags=re.MULTILINE,
    )
    return "\n".join(line.rstrip()[:2000] for line in text.splitlines())


def safe(text):
    # Quote log text as data. Keep it out of Markdown links, mentions and issue markers.
    lines = ["[redacted]" if SECRET.search(line) else line for line in text.splitlines()]
    return "\n".join(lines).replace("```", "'''").replace("@", "＠").replace("<!--", "‹!--")


def classify_kind(evidence: str) -> str:
    if WRONG_RESULT.search(evidence):
        return "wrong-result"
    if CRASH.search(evidence):
        return "crash"
    return ""


def issue_labels(run, failure) -> list[str]:
    out = ["ci-failure", "bug"]
    if run.get("name") == "Seeded SQL correctness":
        out.append("found-by:fuzz")
    kind = classify_kind(failure.evidence)
    if kind:
        out.append(f"kind:{kind}")
    if failure.area:
        out.append(f"area:{failure.area}")
    return out


def replay(job, log, test, evidence=""):
    # Prefer strict allowlisted single-seed `replay=...` lines emitted by F1..F5 and DST harnesses.
    for text in (evidence, log):
        if not text:
            continue
        match = REPLAY_LINE.search(text)
        if match:
            return match[1]
    # Only interpolate known identifiers and numeric settings into fixed commands.
    layout = re.search(
        r"^Replay locally with PROPTEST_CASES=(\d+) PROPTEST_RNG_SEED=(\d+)",
        log,
        re.MULTILINE,
    )
    if layout:
        return (
            f"PROPTEST_CASES={layout[1]} PROPTEST_RNG_SEED={layout[2]} "
            "cargo test --locked --release -p goose-distributed --test unit layout_property"
        )
    dst = re.search(r"replay=GOOSE_DST_SEED=(\d+) GOOSE_DST_SCENARIO=([a-zA-Z0-9_-]+) ", log)
    if dst:
        return (
            f"GOOSE_DST_SEED={dst[1]} GOOSE_DST_SCENARIO={dst[2]} "
            "cargo run --locked --release -p goose-test-utils --bin goose-dst"
        )
    soak = re.search(r"^sql_metamorphic_fuzzer base=(\d+) seeds=(\d+)$", log, re.MULTILINE)
    if soak:
        return (
            f"GOOSE_OPT_FUZZ_SEED_BASE={soak[1]} GOOSE_OPT_FUZZ_SEEDS={soak[2]} "
            "cargo test --locked --release -p goose-test-utils --test sql_metamorphic_fuzzer "
            "sql_metamorphic_differential_gate -- --nocapture"
        )
    seed = re.search(r"^ +GOOSE_SQL_TEST_SEED: (\d+)$", log, re.MULTILINE)
    cpu = re.search(r"^ +GOOSE_SQL_SEARCH_CPU_MS: (\d+)$", log, re.MULTILINE)
    if seed and cpu:
        return (
            f"GOOSE_SQL_SEARCH_CPU_MS={cpu[1]} GOOSE_SQL_TEST_SEED={seed[1]} "
            "cargo test --locked --release -p goose-test-utils --test optimizer_shapes "
            "compare_random_and_coverage -- --ignored --nocapture"
        )
    sweep = re.search(
        r"^(optimizer_shapes|seeded_sql) direction=(\w+) start=(\d+) cases=(\d+)$",
        log,
        re.MULTILINE,
    )
    if sweep:
        return (
            f"GOOSE_SQL_DIRECTION={sweep[2]} GOOSE_SQL_TEST_SEED={sweep[3]} "
            f"GOOSE_SQL_TEST_CASES={sweep[4]} cargo test --locked --release "
            f"-p goose-test-utils --test {sweep[1]} -- --nocapture"
        )
    for step in job["steps"]:
        if step["conclusion"] == "failure":
            name = step["name"]
            if name.startswith("Workspace tests ("):
                command = "cargo nextest run --workspace --tests --examples --locked --no-fail-fast"
                return command + " -- " + test if re.fullmatch(r"[\w:]+", test) else command
            if name in (
                "Unit tests",
                "Unit tests on Windows MSVC",
                "Behavior tests",
                "Integration tests",
            ):
                command = "cargo x test --layer " + name.split()[0].lower()
                if re.fullmatch(r"[\w:]+", test):
                    command += " -- " + test
                return command
            if name == "Documentation tests":
                return "cargo test --workspace --doc"
            if name == "Release benchmark smoke test":
                return "cargo x bench --quick"
            if name in ("Run cargo x lint", "Run cargo x check"):
                return name[4:]
    return ""


@dataclass
class Failure:
    key: str
    title: str
    area: str
    evidence: str
    command: str

    @property
    def marker(self):
        digest = hashlib.sha256(self.key.encode()).hexdigest()
        return f"<!-- goose-ci:v1:{digest} -->"


def failures(job, log):
    log = clean(log)
    # A sweep shard interleaves seven directions. Keep each seed range next to
    # its own failure, including when multiple directions fail in one shard.
    streams = {}
    for direction, line in re.findall(r"^goose-sweep\[(\w+)\] (.*)$", log, re.MULTILINE):
        streams.setdefault(direction, []).append(line)
    if streams:
        for direction, lines in streams.items():
            stream = "\n".join(lines)
            if "test result: ok." in stream and "test result: FAILED." not in stream:
                continue
            for failure in diagnostics(job, stream):
                failure.key += ":" + direction
                failure.title += " (" + direction + ")"
                yield failure
        return
    yield from diagnostics(job, log)


def excerpt(output):
    # Proptest prints each shrinking attempt before the minimized input.
    detail = re.split(r"\n(?: *thread '|failures:|##\[)", output[:6000], maxsplit=1)[0]
    minimal = output.find("minimal failing input:")
    if minimal >= 0 and "minimal failing input:" not in detail:
        detail += "\n" + output[minimal : minimal + 3500].split("successes:")[0]
    return detail


def diagnostics(job, log):
    steps = [s["name"] for s in job["steps"] if s["conclusion"] == "failure"]
    if not steps:
        return
    job_context = job["name"] + "\n" + "\n".join(steps)
    # Nextest indents libtest output and repeats failures in its summary.
    # Separate its test blocks so a timeout or process exit also has a name.
    if "Nextest run ID" in log:
        header = re.compile(
            r"^ *(PASS|SKIP|FAIL|TIMEOUT|SIG[A-Z]+|ABORT|EXEC FAIL) +\[[^\n]+?\] +\( *\d+/ *\d+\) +(\S+) +([^\n]+)$",
            re.MULTILINE,
        )
        matches = list(header.finditer(log))
        seen = set()
        for i, match in enumerate(matches):
            status, binary, test = match.groups()
            if status in ("PASS", "SKIP") or (binary, test) in seen:
                continue
            seen.add((binary, test))
            end = matches[i + 1].start() if i + 1 < len(matches) else len(log)
            output = log[match.start() : end]
            if INFRA.search(output):
                continue
            start = output.find("thread '")
            detail = output[start:] if start >= 0 else output[len(match[0]) :]
            body = excerpt(detail)
            area = classify_area(
                f"crates/{binary.split('::')[0]}/",
                body,
                context=f"{test}\n{job_context}",
            )
            yield Failure(
                "rust:" + test,
                test,
                area,
                match[0] + "\n" + body,
                replay(job, log, test, body),
            )
        if seen:
            return
    failed = dict.fromkeys(FAILED.findall(log))
    panics = {}
    for match in PANIC.finditer(log):
        panics.setdefault(match[1], match.start())
    if not failed and INFRA.search(log):
        return
    if not failed and len(panics) == 1:
        failed = panics
    for test in failed:
        start = panics.get(test)
        if start is None:
            start = log.find(f"---- {test} stdout ----")
        if start < 0:
            detail = f"test {test} ... FAILED"
        else:
            end = log.find("\n---- ", start + 1)
            output = log[start : end if end >= 0 else None]
            # Linkers can emit many warnings before the actual disk error.
            if INFRA.search(output):
                continue
            detail = excerpt(output)
        area = classify_area(detail, context=f"{test}\n{job_context}")
        yield Failure(
            "rust:" + test,
            test,
            area,
            detail,
            replay(job, log, test, detail),
        )
    if failed:
        return
    # Build, lint, package and simulation failures may have no Rust test harness.
    diagnostic = re.search(
        r"^(?:error(?:\[\w+\])?:|##\[error\]|seed=|FAILED |FAIL[\t ]|--- FAIL: |Traceback |AssertionError).+",
        log,
        re.MULTILINE,
    )
    if not diagnostic:
        return
    detail = log[diagnostic.start() : diagnostic.start() + 2500].split("##[group]")[0]
    scenario = re.search(r"^scenario=([\w-]+)$", log, re.MULTILINE)
    if scenario:
        name = "simulation " + scenario[1]
        key = name
    else:
        name = job["name"] + " / " + ", ".join(steps)
        # Keep different compiler diagnostics distinct while ignoring line numbers.
        key = name + ":" + re.sub(r"\b\d+\b", "#", diagnostic[0])
    area = classify_area(detail, context=f"{name}\n{job_context}")
    yield Failure("job:" + key, name, area, detail, replay(job, log, "", detail))


def api(path, *, pages=False, data=None, raw=False, method="POST"):
    args = ["gh", "api", path]
    if pages:
        args += ["--paginate", "--slurp"]
    if data is not None:
        args += ["--method", method, "--input", "-"]
    if raw:
        args.append("--allow-escape-sequences")
    result = subprocess.run(
        args,
        input=json.dumps(data).encode() if data is not None else None,
        stdout=subprocess.PIPE,
        check=True,
        timeout=90,
    )
    return result.stdout.decode(errors="replace") if raw else json.loads(result.stdout)


def occurrence(run):
    return f"<!-- goose-ci-run:{run['id']}:{run['run_attempt']} -->"


def describe(repo, run, failure, jobs):
    base = f"https://github.com/{repo}"
    run_url = f"{base}/actions/runs/{run['id']}"
    sha = run["head_sha"]
    links = "\n".join(
        f"- [Job {job['id']}]({run_url}/job/{job['id']}) `{safe(job['name'])}`" for job in jobs[:15]
    )
    if len(jobs) > 15:
        links += f"\n- {len(jobs) - 15} additional jobs in this run"
    command = failure.command
    if command:
        replay = f"```sh\n{command}\n```"
        if "GOOSE_SQL_SEARCH_CPU_MS" in command:
            replay += "\n\nA CPU time limit can change which candidates the search reaches."
    else:
        replay = f"Retry the failed jobs with `gh run rerun {run['id']} --failed -R {repo}`."
    return f"""[{run["name"]} · attempt {run["run_attempt"]}]({run_url}) on [`{sha[:12]}`]({base}/commit/{sha})

{links}

## Reproduction

{replay}

## Failure

```text
{safe(failure.evidence.strip())}
```

{failure.marker}
{occurrence(run)}"""


def failed_steps(job):
    setup = ("Set up job", "Post ", "Run actions/checkout@", "Run Swatinem/rust-cache@")
    return [
        step
        for step in job["steps"]
        if step["conclusion"] == "failure" and not step["name"].startswith(setup)
    ]


def from_steps(job, steps, log):
    # Each test layer runs even after an earlier one fails. Use UTC timestamps
    # to pair its diagnostics with the right replay command.
    if not all(s.get("started_at") and s.get("completed_at") for s in steps):
        yield from failures(job, log)
        return
    lines = log.lstrip("\ufeff").splitlines()
    for step in steps:
        start, end = step["started_at"][:19], step["completed_at"][:19]
        excerpt = "\n".join(line for line in lines if start <= line[:19] <= end)
        yield from failures(dict(job, steps=[step]), excerpt or log)


def collect(root, run):
    path = f"{root}/actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100"
    groups = {}
    missing = []
    for page in api(path, pages=True):
        for job in page["jobs"]:
            if job["conclusion"] != "failure" or job["name"] == "required":
                continue
            steps = failed_steps(job)
            if not steps:
                continue
            try:
                log = api(f"{root}/actions/jobs/{job['id']}/logs", raw=True)
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                missing.append(job["id"])
                continue
            for failure in from_steps(job, steps, log):
                _, jobs = groups.setdefault(failure.key, (failure, []))
                if not jobs or jobs[-1]["id"] != job["id"]:
                    jobs.append(job)
    return groups.values(), missing


def already_reported(issue, path, run):
    marker = occurrence(run)
    if marker in issue["body"]:
        return True
    if not issue["comments"]:
        return False
    return any(
        marker in (comment["body"] or "")
        for page in api(path + "?per_page=100", pages=True)
        for comment in page
        if (comment.get("user") or {}).get("login") == "github-actions[bot]"
    )


def report(repo, run, publish=False):
    if not eligible(repo, run):
        return
    root = f"repos/{repo}"
    groups, missing = collect(root, run)
    if groups:
        record(repo, run, groups, publish)
    elif not missing:
        print("No reportable failures.")
    if missing:
        sys.exit(f"Could not read logs for jobs {missing}. Retry the reporter.")


def record(repo, run, groups, publish):
    root = f"repos/{repo}"
    # List labeled issues directly so a recently created issue need not be search-indexed.
    issues = [
        i
        for page in api(f"{root}/issues?labels=ci-failure&state=all&per_page=100", pages=True)
        for i in page
        if "pull_request" not in i
    ]
    labels = {label["name"] for page in api(f"{root}/labels?per_page=100", pages=True) for label in page}
    for failure, jobs in groups:
        issue = next((i for i in issues if failure.marker in (i["body"] or "")), None)
        body = describe(repo, run, failure, jobs)
        title = f"[CI] {safe(failure.title)[:180]}"
        if issue:
            number = issue["number"]
            path = f"{root}/issues/{number}/comments"
            if already_reported(issue, path, run):
                print(f"Already recorded in #{number}.")
                continue
            print(f"Update #{number}.")
            if publish:
                if issue["state"] == "closed" and issue.get("state_reason") == "completed":
                    api(
                        f"{root}/issues/{number}",
                        method="PATCH",
                        data={"state": "open"},
                    )
                api(path, data={"body": body})
        else:
            print(f"New issue for job {jobs[0]['id']}.")
            if publish:
                labels_to_apply = issue_labels(run, failure)
                for label in labels_to_apply:
                    if label not in labels:
                        api(
                            f"{root}/labels",
                            data={"name": label, "color": LABEL_COLORS.get(label, "1D76DB")},
                        )
                        labels.add(label)
                created = api(
                    f"{root}/issues",
                    data={"title": title, "body": body, "labels": labels_to_apply},
                )
                print(f"Created #{created['number']}.")
        if not publish:
            print(title, body, sep="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--run", type=int, help="preview a run without writing any issues")
    mode.add_argument("--publish", action="store_true", help="handle a workflow_run event")
    args = parser.parse_args()
    repo = os.environ["GITHUB_REPOSITORY"]
    if args.publish:
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
        if os.environ["GITHUB_EVENT_NAME"] != "workflow_run" or event["action"] != "completed":
            parser.error("publishing requires a completed workflow_run event")
        run = event["workflow_run"]
    else:
        run = api(f"repos/{repo}/actions/runs/{args.run}")
    report(repo, run, args.publish)


if __name__ == "__main__":
    main()
