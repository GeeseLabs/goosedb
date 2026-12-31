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

"""Lightweight anti-drift validator for GooseDB documentation and code snippets.

Zero third-party dependencies (Python 3.11+ standard library only).
Checks:
1. Every fenced ```toml block in README.md, python/README.md, and docs/**/*.md
   (plus the Goosefile.toml snippet in ConsoleHome.vue) parses cleanly with tomllib.
2. Known deprecated/broken doc patterns (e.g. `timezone =`, removed CLI subcommands
   `goose sql|inspect|copy|diff`, `goose flock up|down|ls|profiles`, `--agent`/`--no-agent`,
   `GOOSE_AGENT_MODE`/`GOOSE_AI_CMD`/`GOOSE_FLOCK_DIR`, `use =` under `[defaults]`,
   `goose:local`, legacy `mount ... iceberg` / `auth = secret.`,
   `play.goosedb.org/query`, `v0.1-dev` nav text) do not regress in live docs.
3. Internal Markdown links resolve to existing files in the repository.
4. `docs/public/_redirects` entries are syntactically valid.
"""

from __future__ import annotations

import pathlib
import re
import shutil
import subprocess
import sys
import tomllib

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
DOCS_ROOT = REPO_ROOT / "docs"

SKIP_DIRS = {
    "node_modules",
    ".vitepress",
    "dist",
    "cache",
}

FENCE_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})([^\n]*)$")
MD_LINK_RE = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")

# Patterns that must not reappear in live guides, references, READMEs, or homepage.
# Blog posts under docs/blog/ and docs/zh/blog/ are historical write-ups and exempt
# from prose deprecation checks (though TOML blocks and links are still checked).
FORBIDDEN_LIVE_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\bgoose\s+sql\b"), "removed subcommand `goose sql`; pass `-c` / `-f` directly to root `goose`"),
    (re.compile(r"\bgoose\s+(?:inspect|copy|diff)\b"), "removed zero-SQL wrapper subcommand; use SQL (`DESCRIBE`/`SUMMARIZE`/`COPY`), `-o`, or Unix `diff`"),
    (re.compile(r"\bgoose\s+flock\s+(?:up|down|ls|profiles)\b"), "removed local `goose flock` daemon subcommand; `goose flock` operates remote Flocks (`status|workers|drain|undrain|reload`)"),
    (re.compile(r"(?<!\w)--(?:no-)?agent\b"), "removed `--agent`/`--no-agent` flag; non-TTY stdout defaults to pure TSV or use `--format jsonl`"),
    (re.compile(r"\b(?:GOOSE_AGENT_MODE|GOOSE_AI_CMD|GOOSE_FLOCK_DIR)\b"), "removed CLI environment variable"),
    (re.compile(r"\bgoose:local\b"), "unpublished image tag `goose:local`; use `ghcr.io/geeselabs/goosedb:<tag>`"),
    (re.compile(r"play\.goosedb\.org/query\b"), "deprecated playground URL `/query`; use `https://play.goosedb.org/api/v1/query`"),
    (re.compile(r"\bSET\s+timezone\s*=", re.IGNORECASE), "unsupported `SET timezone =` session setting"),
    (re.compile(r"\bauth\s*=\s*secret\."), "legacy `auth = secret.<name>` syntax; use `[auth.<name>]` + `auth = \"<name>\"`"),
    (re.compile(r"\bmount\s+\S+\s+(?:iceberg(?:_rest)?|directory)\b"), "legacy `mount ...` syntax; use `[catalogs.<name>]` TOML"),
]


def is_exempt_removed_cli_note(rel: str, line: str) -> bool:
    return rel == "docs/reference/cli.md" and "removed `goose sql` subcommand" in line


def iter_markdown_files() -> list[pathlib.Path]:
    files: list[pathlib.Path] = []
    for top in (REPO_ROOT / "README.md", REPO_ROOT / "python" / "README.md"):
        if top.is_file():
            files.append(top)
    for path in sorted(DOCS_ROOT.rglob("*.md")):
        if any(part in SKIP_DIRS for part in path.relative_to(DOCS_ROOT).parts):
            continue
        files.append(path)
    return files


def is_blog_file(path: pathlib.Path) -> bool:
    rel = path.relative_to(REPO_ROOT).as_posix()
    return rel.startswith("docs/blog/") or rel.startswith("docs/zh/blog/")


def extract_fenced_blocks(text: str) -> tuple[list[tuple[int, str, str]], list[tuple[int, str]]]:
    """Return (fenced_blocks[(start_line, lang, body)], non_fenced_lines[(line_no, line)])."""
    blocks: list[tuple[int, str, str]] = []
    prose_lines: list[tuple[int, str]] = []

    in_fence = False
    fence_char = ""
    fence_len = 0
    block_lang = ""
    block_start = 0
    block_lines: list[str] = []

    for idx, line in enumerate(text.splitlines(), start=1):
        if not in_fence:
            m = FENCE_RE.match(line)
            if m:
                in_fence = True
                fence_char = m.group(2)[0]
                fence_len = len(m.group(2))
                block_lang = m.group(3).strip().split()[0].lower() if m.group(3).strip() else ""
                block_start = idx
                block_lines = []
            else:
                prose_lines.append((idx, line))
        else:
            stripped = line.lstrip(" \t")
            if stripped.startswith(fence_char * fence_len) and stripped.strip(fence_char + " \t") == "":
                blocks.append((block_start, block_lang, "\n".join(block_lines)))
                in_fence = False
            else:
                block_lines.append(line)

    return blocks, prose_lines


def check_toml_snippet(rel: str, start_line: int, body: str, errors: list[str]) -> None:
    try:
        parsed = tomllib.loads(body)
    except tomllib.TOMLDecodeError as exc:
        errors.append(f"{rel}:{start_line}: invalid TOML snippet: {exc}")
        return

    defaults = parsed.get("defaults")
    if isinstance(defaults, dict):
        if "timezone" in defaults:
            errors.append(f"{rel}:{start_line}: invalid `[defaults].timezone` key in TOML snippet")
        if "use" in defaults:
            errors.append(f"{rel}:{start_line}: deprecated `[defaults].use` key in TOML snippet; use `catalog`")


def resolve_doc_link(source_file: pathlib.Path, target: str) -> bool:
    if target.startswith(("http://", "https://", "mailto:", "tel:", "#")):
        return True
    if target.startswith("<") and target.endswith(">"):
        target = target[1:-1]

    path_part = target.split("#", 1)[0].split("?", 1)[0]
    if not path_part:
        return True

    # Ignore VitePress generated assets and feed URLs
    if path_part in ("/feed.xml", "/zh/feed.xml", "/llms.txt", "/llms-full.txt"):
        return True

    candidates: list[pathlib.Path] = []
    if path_part.startswith("/"):
        rel_site = path_part.lstrip("/")
        if rel_site == "":
            candidates.append(DOCS_ROOT / "index.md")
        else:
            candidates.append(DOCS_ROOT / rel_site)
            candidates.append(DOCS_ROOT / "public" / rel_site)
            if rel_site.endswith("/"):
                candidates.append(DOCS_ROOT / rel_site / "index.md")
            else:
                candidates.append(DOCS_ROOT / f"{rel_site}.md")
                candidates.append(DOCS_ROOT / rel_site / "index.md")
            if rel_site.endswith(".html"):
                stem = rel_site[:-5]
                candidates.append(DOCS_ROOT / f"{stem}.md")
                candidates.append(DOCS_ROOT / stem / "index.md")
    else:
        base = source_file.parent
        resolved = (base / path_part).resolve()
        candidates.append(resolved)
        if path_part.endswith("/"):
            candidates.append(resolved / "index.md")
        elif not resolved.suffix:
            candidates.append(pathlib.Path(f"{resolved}.md"))
            candidates.append(resolved / "index.md")
        elif resolved.suffix == ".html":
            stem = resolved.with_suffix("")
            candidates.append(stem.with_suffix(".md"))
            candidates.append(stem / "index.md")

    return any(c.exists() for c in candidates)


def check_console_home(errors: list[str]) -> int:
    home = DOCS_ROOT / ".vitepress" / "theme" / "components" / "ConsoleHome.vue"
    if not home.is_file():
        return 0
    text = home.read_text(encoding="utf-8")
    rel = home.relative_to(REPO_ROOT).as_posix()
    count = 0
    for m in re.finditer(r"file:\s*'Goosefile\.toml',\s*code:\s*`([^`]*)`", text, re.DOTALL):
        line_no = text[: m.start()].count("\n") + 1
        check_toml_snippet(rel, line_no, m.group(1), errors)
        count += 1
    return count


def check_sidebars(errors: list[str]) -> None:
    for name in ("en.ts", "zh.ts"):
        sidebar = DOCS_ROOT / ".vitepress" / "sidebar" / name
        if not sidebar.is_file():
            continue
        text = sidebar.read_text(encoding="utf-8")
        rel = sidebar.relative_to(REPO_ROOT).as_posix()
        if "v0.1-dev" in text:
            errors.append(f"{rel}: stale `v0.1-dev` label found in sidebar/nav config")


def check_redirects(errors: list[str]) -> None:
    redirects = DOCS_ROOT / "public" / "_redirects"
    if not redirects.is_file():
        errors.append("docs/public/_redirects: file missing")
        return
    for idx, raw in enumerate(redirects.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) != 3 or not parts[0].startswith("/") or not parts[1].startswith("/") or parts[2] not in ("301", "302", "307", "308"):
            errors.append(f"docs/public/_redirects:{idx}: malformed redirect rule `{line}`")


def check_shell_snippet(rel: str, start_line: int, body: str, bash_bin: str | None, errors: list[str]) -> bool:
    if not bash_bin:
        return False
    # Skip command syntax templates containing angle-bracket placeholders or interactive `$ ` prompts
    if re.search(r"<[A-Za-z0-9_|-]+>", body) or any(
        line.lstrip().startswith("$ ") for line in body.splitlines()
    ):
        return False
    res = subprocess.run([bash_bin, "-n"], input=body, text=True, capture_output=True)
    if res.returncode != 0:
        detail = res.stderr.strip().splitlines()[0] if res.stderr.strip() else "syntax error"
        errors.append(f"{rel}:{start_line}: invalid shell snippet: {detail}")
    return True


def main() -> int:
    errors: list[str] = []
    md_files = iter_markdown_files()
    toml_count = 0
    shell_count = 0
    link_count = 0
    bash_bin = shutil.which("bash")

    for md_file in md_files:
        rel = md_file.relative_to(REPO_ROOT).as_posix()
        text = md_file.read_text(encoding="utf-8")
        blocks, prose_lines = extract_fenced_blocks(text)

        # 1. Validate fenced TOML / shell blocks & forbidden patterns inside code blocks
        for start_line, lang, body in blocks:
            if lang == "toml":
                toml_count += 1
                check_toml_snippet(rel, start_line, body, errors)
            elif lang in ("sh", "bash"):
                if check_shell_snippet(rel, start_line, body, bash_bin, errors):
                    shell_count += 1
            if not is_blog_file(md_file):
                if re.search(r"^\s*timezone\s*=", body, re.MULTILINE):
                    errors.append(f"{rel}:{start_line}: invalid `timezone =` key in code block")
                for pat, msg in FORBIDDEN_LIVE_PATTERNS:
                    if pat.search(body):
                        errors.append(f"{rel}:{start_line}: {msg}")

        # 2. Check forbidden patterns in live prose & validate internal links
        for line_no, line in prose_lines:
            if not is_blog_file(md_file) and not is_exempt_removed_cli_note(rel, line):
                for pat, msg in FORBIDDEN_LIVE_PATTERNS:
                    if pat.search(line):
                        errors.append(f"{rel}:{line_no}: {msg}")

            # Strip inline code spans before scanning Markdown links so examples like `[a](b)` in backticks are ignored
            cleaned = re.sub(r"`[^`]*`", "", line)
            for match in MD_LINK_RE.finditer(cleaned):
                target = match.group(1)
                link_count += 1
                if not resolve_doc_link(md_file, target):
                    errors.append(f"{rel}:{line_no}: broken internal link `{target}`")

    toml_count += check_console_home(errors)
    check_sidebars(errors)
    check_redirects(errors)

    if errors:
        print(f"Doc snippet validation FAILED with {len(errors)} issue(s):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"Doc snippet validation PASSED: {len(md_files)} markdown files, "
        f"{toml_count} TOML snippets, {shell_count} shell snippets, {link_count} links checked."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
