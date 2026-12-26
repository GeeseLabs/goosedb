#!/usr/bin/env python3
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

"""CI guard preventing ad-hoc float tolerances in tests and sqllogictest files.

Checks:
1. Rust tests (`crates/**/tests/**`, `crates/**/examples/**`, `#[cfg(test)]` blocks):
   flags ad-hoc `.abs() < eps` / `.abs() <= eps` epsilon assertions outside
   `crates/goose-test-utils/src/comparison.rs` and the explicit allowlist.
2. Python test/bench scripts (`scripts/**/*.py`, `benchmarks/verify/**/*.py`):
   flags `math.isclose` / `pytest.approx` / `assertAlmostEqual`, `abs(a - b) <= tol`
   comparisons, and blanket `*_TOL` constants outside the allowlist.
3. sqllogictest files (`tests/sqllogictest/**/*.slt`):
   validates `policy <col> ulp|relative <max> <justification>` directives.
"""

from __future__ import annotations

import argparse
import ast
import json
import math
import re
import sys
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ALLOWLIST = Path(__file__).resolve().with_name("test-tolerance-allowlist.json")

CANONICAL_RUST_FILES = {
    "crates/goose-test-utils/src/comparison.rs",
}
SKIP_PY_FILES = {
    "scripts/check-test-tolerances.py",
    "scripts/test_check_test_tolerances.py",
}
SKIP_DIRS = {".git", "target", "node_modules", "__pycache__", ".venv", "venv"}


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    rule: str
    message: str
    symbol: str | None = None

    def key(self) -> tuple[str, str, str | None]:
        return (self.path, self.rule, self.symbol)

    def format(self) -> str:
        sym = f" [{self.symbol}]" if self.symbol else ""
        return f"{self.path}:{self.line}: {self.rule}{sym}: {self.message}"


# --------------------------------------------------------------------------- #
# Rust checks (lightweight line/scope scanner for test code)
# --------------------------------------------------------------------------- #

_RUST_FN_RE = re.compile(r"\bfn\s+([A-Za-z_]\w*)\b")
_RUST_ABS_CMP_RE = re.compile(
    r"\.\s*abs\s*\(\s*\)\s*(?:<=?)\s*"
    r"(?:[\w.]+\s*\*\s*)?"
    r"(?:[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?(?:_?f(?:32|64))?|[A-Za-z_]\w*(?:eps|tol|delta|margin|bound)\w*)",
    re.IGNORECASE,
)
_RUST_TOL_LHS_RE = re.compile(
    r"(?:\b\w*(?:eps|tol|delta|margin)\w*|[0-9]+\.[0-9]+(?:[eE][+-]?[0-9]+)?(?:_?f(?:32|64))?)\s*(?:>=?)\s*[^;]*\.\s*abs\s*\(\s*\)",
    re.IGNORECASE,
)
_CFG_TEST_RE = re.compile(r"#\[\s*cfg\s*\(\s*test\s*\)\s*\]")
_TEST_ATTR_RE = re.compile(r"#\[\s*(?:[\w:]+::)?test\b")


def _strip_rust_line_comment(line: str) -> str:
    in_str = False
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if in_str:
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "/" and idx + 1 < len(line) and line[idx + 1] == "/":
            return line[:idx]
    return line


def _is_rust_test_file(rel: str) -> bool:
    parts = Path(rel).parts
    if not parts or parts[0] != "crates" or not rel.endswith(".rs"):
        return False
    return (
        "tests" in parts
        or "examples" in parts
        or rel.endswith("_tests.rs")
        or rel.endswith("/tests.rs")
    )


def check_rust(rel: str, src: str) -> list[Finding]:
    if rel in CANONICAL_RUST_FILES:
        return []
    full_test = _is_rust_test_file(rel)
    findings: list[Finding] = []
    brace_depth = 0
    test_scope_depth: int | None = 0 if full_test else None
    pending_test_scope = False
    current_fn: str | None = None
    fn_depth: int | None = None
    in_block_comment = False

    for lineno, raw in enumerate(src.splitlines(), start=1):
        line = raw
        if in_block_comment:
            end = line.find("*/")
            if end == -1:
                continue
            line = line[end + 2 :]
            in_block_comment = False
        while "/*" in line:
            start = line.find("/*")
            end = line.find("*/", start + 2)
            if end == -1:
                line = line[:start]
                in_block_comment = True
                break
            line = line[:start] + " " + line[end + 2 :]
        code = _strip_rust_line_comment(line)

        if not full_test and (_CFG_TEST_RE.search(code) or _TEST_ATTR_RE.search(code)):
            pending_test_scope = True

        fn_match = _RUST_FN_RE.search(code)
        if fn_match and fn_depth is None:
            current_fn = fn_match.group(1)
            if "{" in code:
                fn_depth = brace_depth

        opens = code.count("{")
        closes = code.count("}")
        if pending_test_scope and opens > 0:
            test_scope_depth = brace_depth
            pending_test_scope = False

        in_test = test_scope_depth is not None
        if in_test and (_RUST_ABS_CMP_RE.search(code) or _RUST_TOL_LHS_RE.search(code)):
            findings.append(
                Finding(
                    path=rel,
                    line=lineno,
                    rule="rust-epsilon-compare",
                    symbol=current_fn,
                    message=(
                        "ad-hoc `.abs()` tolerance comparison in test code; "
                        "use exact comparison or `goose_test_utils::comparison`"
                    ),
                )
            )

        brace_depth = max(0, brace_depth + opens - closes)
        if fn_depth is not None and brace_depth <= fn_depth:
            current_fn = None
            fn_depth = None
        if not full_test and test_scope_depth is not None and brace_depth <= test_scope_depth:
            test_scope_depth = None
    return findings


# --------------------------------------------------------------------------- #
# Python AST checks
# --------------------------------------------------------------------------- #

_APPROX_CALLS = {"isclose", "approx", "assertAlmostEqual", "assertNotAlmostEqual"}
_BLANKET_TOL_RE = re.compile(r"^(?:DEFAULT_)?(?:ABS|REL)_TOL(?:ERANCE)?$")


def _call_leaf(node: ast.Call) -> str:
    if isinstance(node.func, ast.Name):
        return node.func.id
    if isinstance(node.func, ast.Attribute):
        return node.func.attr
    return ""


def _is_abs_diff(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Call)
        and _call_leaf(node) == "abs"
        and len(node.args) == 1
        and isinstance(node.args[0], ast.BinOp)
        and isinstance(node.args[0].op, ast.Sub)
    )


def check_python(rel: str, src: str) -> list[Finding]:
    if rel in SKIP_PY_FILES:
        return []
    try:
        tree = ast.parse(src, filename=rel)
    except SyntaxError:
        return []
    findings: list[Finding] = []

    class Visitor(ast.NodeVisitor):
        def __init__(self) -> None:
            self.fn_stack: list[str] = []

        @property
        def symbol(self) -> str | None:
            return self.fn_stack[-1] if self.fn_stack else None

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self.fn_stack.append(node.name)
            self.generic_visit(node)
            self.fn_stack.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_Assign(self, node: ast.Assign) -> None:
            if not self.fn_stack:
                for target in node.targets:
                    if isinstance(target, ast.Name) and _BLANKET_TOL_RE.match(target.id):
                        findings.append(
                            Finding(
                                path=rel,
                                line=node.lineno,
                                rule="py-blanket-tolerance",
                                symbol=None,
                                message=f"blanket tolerance constant `{target.id}` requires explicit allowlist entry",
                            )
                        )
            self.generic_visit(node)

        def visit_Call(self, node: ast.Call) -> None:
            leaf = _call_leaf(node)
            if leaf in _APPROX_CALLS:
                findings.append(
                    Finding(
                        path=rel,
                        line=node.lineno,
                        rule="py-approx-helper",
                        symbol=self.symbol,
                        message=f"approximate comparison helper `{leaf}` requires explicit allowlist entry",
                    )
                )
            self.generic_visit(node)

        def visit_Compare(self, node: ast.Compare) -> None:
            terms = [node.left, *node.comparators]
            if any(_is_abs_diff(t) for t in terms):
                findings.append(
                    Finding(
                        path=rel,
                        line=node.lineno,
                        rule="py-epsilon-compare",
                        symbol=self.symbol,
                        message="`abs(a - b)` tolerance comparison requires explicit allowlist entry",
                    )
                )
            self.generic_visit(node)

    Visitor().visit(tree)
    return findings


# --------------------------------------------------------------------------- #
# sqllogictest policy directives
# --------------------------------------------------------------------------- #

_SLT_BODY_START = ("statement", "query")


def _check_policy(words: list[str], lineno: int, bad) -> int | None:
    if len(words) < 4:
        bad(lineno, "expected `policy <column> ulp|relative <max> <justification>`")
        return None
    col_text, kind, bound = words[1], words[2].lower(), words[3]
    col = int(col_text) if col_text.isdigit() and int(col_text) > 0 else None
    if col is None:
        bad(lineno, f"policy column `{col_text}` is not a 1-based column index")
    if kind == "ulp":
        if not bound.isdigit() or int(bound) < 1:
            bad(lineno, f"ulp bound `{bound}` must be an integer >= 1")
    elif kind == "relative":
        try:
            val = float(bound)
        except ValueError:
            val = math.nan
        if not (math.isfinite(val) and 0.0 < val < 1.0):
            bad(lineno, f"relative bound `{bound}` must be finite and in (0, 1)")
    else:
        bad(lineno, f"policy kind `{words[2]}` must be `ulp` or `relative`")
    if len([w for w in words[4:] if re.search(r"\w", w)]) < 3:
        bad(lineno, "policy needs a justification of at least three words")
    return col


def check_slt(rel: str, src: str) -> list[Finding]:
    findings: list[Finding] = []
    in_body = False
    pending: list[tuple[int, int | None]] = []

    def bad(lineno: int, msg: str) -> None:
        findings.append(Finding(rel, lineno, "slt-policy", msg))

    for lineno, raw in enumerate(src.splitlines(), start=1):
        line = raw.strip()
        if in_body:
            if not line:
                in_body = False
            continue
        words = line.split()
        if words and words[0] == "policy":
            pending.append((lineno, _check_policy(words, lineno, bad)))
            continue
        if pending:
            if words and words[0] in ("query", "query_oracle"):
                types = words[1] if words[0] == "query" and len(words) > 1 else ""
                seen: set[int] = set()
                for plineno, col in pending:
                    if col is None:
                        continue
                    if col in seen:
                        bad(plineno, f"duplicate policy for column {col}")
                    seen.add(col)
                    if types and col > len(types):
                        bad(plineno, f"policy names column {col} but query declares {len(types)}")
                    elif types and types[col - 1] != "R":
                        bad(plineno, f"policy column {col} has type `{types[col - 1]}`; only R takes a bound")
            else:
                for plineno, _ in pending:
                    bad(plineno, "policy must be immediately followed by `query` or `query_oracle`")
            pending = []
        if words and words[0] in _SLT_BODY_START:
            in_body = True
    for plineno, _ in pending:
        bad(plineno, "policy must be immediately followed by `query` or `query_oracle`")
    return findings


# --------------------------------------------------------------------------- #
# Discovery, allowlist, and driver
# --------------------------------------------------------------------------- #

def discover(root: Path) -> list[str]:
    out: list[str] = []
    for base, suffix in (
        (root / "crates", ".rs"),
        (root / "scripts", ".py"),
        (root / "benchmarks" / "verify", ".py"),
        (root / "tests" / "sqllogictest", ".slt"),
    ):
        if not base.exists():
            continue
        for path in sorted(base.rglob(f"*{suffix}")):
            if any(part in SKIP_DIRS for part in path.parts):
                continue
            out.append(path.relative_to(root).as_posix())
    return out


def check_file(root: Path, rel: str) -> list[Finding]:
    src = (root / rel).read_text(encoding="utf-8")
    if rel.endswith(".rs"):
        return check_rust(rel, src)
    if rel.endswith(".py"):
        return check_python(rel, src)
    if rel.endswith(".slt"):
        return check_slt(rel, src)
    return []


def load_allowlist(path: Path) -> list[dict]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError(f"{path}: allowlist must be a JSON array")
    for entry in data:
        for req in ("path", "rule", "justification"):
            if not isinstance(entry.get(req), str) or not entry[req].strip():
                raise ValueError(f"{path}: allowlist entry missing non-empty `{req}`: {entry}")
    return data


def run(root: Path, paths: list[str] | None = None, allowlist: Path | None = None) -> list[Finding]:
    targets = paths if paths is not None else discover(root)
    raw_findings: list[Finding] = []
    for rel in targets:
        raw_findings.extend(check_file(root, rel))

    al_path = allowlist if allowlist is not None else (root / "scripts" / "test-tolerance-allowlist.json")
    entries = load_allowlist(al_path) if al_path.exists() else []
    allowed_keys = {(e["path"], e["rule"], e.get("symbol")) for e in entries}
    matched_keys: set[tuple[str, str, str | None]] = set()

    violations: list[Finding] = []
    for f in raw_findings:
        if f.key() in allowed_keys:
            matched_keys.add(f.key())
        else:
            violations.append(f)

    if paths is None:
        al_rel = al_path.relative_to(root).as_posix() if al_path.is_relative_to(root) else str(al_path)
        for e in entries:
            key = (e["path"], e["rule"], e.get("symbol"))
            if key not in matched_keys:
                violations.append(
                    Finding(
                        path=al_rel,
                        line=1,
                        rule="stale-allowlist",
                        symbol=e.get("symbol"),
                        message=f"unused allowlist entry for {e['path']} ({e['rule']})",
                    )
                )
    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Enforce zero-tolerance test comparison policy.")
    parser.add_argument("paths", nargs="*", help="Optional repo-relative files to check.")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--allowlist", type=Path, default=None)
    args = parser.parse_args(argv)
    violations = run(args.root, args.paths or None, args.allowlist)
    if violations:
        for v in violations:
            print(v.format(), file=sys.stderr)
        print(f"Found {len(violations)} test-tolerance policy violation(s).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
