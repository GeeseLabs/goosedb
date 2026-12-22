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

"""Declarative Goosefile rendering and `goose workspace check` validation helpers."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

WORKSPACES_DIR = Path(__file__).resolve().parent.parent / "workspaces"

WORKSPACE_TEMPLATES: dict[tuple[str, str], str] = {
    ("tpcds", "parquet"): "tpcds_sf1000.Goosefile.toml",
    ("tpcds", "goose"): "tpcds_sf1000.Goosefile.toml",
    ("tpch", "parquet"): "tpch_sf1000.Goosefile.toml",
    ("tpch", "goose"): "tpch_sf1000_goose.Goosefile.toml",
    ("clickbench", "parquet"): "clickbench.Goosefile.toml",
    ("clickbench", "goose"): "clickbench.Goosefile.toml",
}

_TABLE_HEADER_RE = re.compile(r"^\[tables\.([A-Za-z0-9_]+)\]\s*$")


def workspace_template_path(suite: str, *, fmt: str = "parquet") -> Path:
    key = (suite.lower(), fmt.lower())
    if key not in WORKSPACE_TEMPLATES:
        raise ValueError(f"Unsupported workspace template for suite={suite!r}, fmt={fmt!r}")
    return WORKSPACES_DIR / WORKSPACE_TEMPLATES[key]


def render_workspace_toml(
    suite: str,
    data_uri: str | Path | None = None,
    *,
    fmt: str = "parquet",
    region: str = "us-east-1",
    s3_scope: str | None = None,
) -> str:
    """Render a declarative benchmark Goosefile.toml with `${GOOSE_BENCH_DATA_URI}` resolved.

    When `data_uri` targets `s3://`, automatically injects `[auth.bench_s3]` (`aws_chain`)
    and binds `auth = "bench_s3"` on every declared `[tables.*]` entry so both single-node
    and Flock clusters share one canonical declarative workspace.
    """
    raw_uri = str(data_uri) if data_uri is not None else os.environ.get("GOOSE_BENCH_DATA_URI", "")
    resolved_uri = raw_uri.rstrip("/")
    if not resolved_uri:
        raise ValueError("data_uri or GOOSE_BENCH_DATA_URI must be set to render a Goosefile")

    template_path = workspace_template_path(suite, fmt=fmt)
    text = template_path.read_text()

    # ClickBench & TPC-DS native .goose derive `.goose` URIs + `format = "goose"` from their templates.
    if suite.lower() == "clickbench" and fmt.lower() == "goose":
        text = text.replace('/hits.parquet"', '/hits.goose"').replace('format = "parquet"', 'format = "goose"')
    elif suite.lower() == "tpcds" and fmt.lower() == "goose":
        text = re.sub(
            r'^(uri = "\$\{GOOSE_BENCH_DATA_URI\}/[A-Za-z0-9_]+)"$',
            r'\1.goose"',
            text,
            flags=re.MULTILINE,
        ).replace('format = "parquet"', 'format = "goose"')

    rendered = text.replace("${GOOSE_BENCH_DATA_URI}", resolved_uri)

    if resolved_uri.startswith("s3://"):
        bucket = resolved_uri[5:].split("/", 1)[0]
        scope = s3_scope or f"s3://{bucket}/"
        auth_block = (
            "\n[auth.bench_s3]\n"
            'type = "aws_chain"\n'
            f"region = {json.dumps(region)}\n"
            f"scope = {json.dumps(scope)}\n"
        )
        out_lines: list[str] = []
        inserted_auth = False
        for line in rendered.splitlines():
            if not inserted_auth and _TABLE_HEADER_RE.match(line):
                out_lines.append(auth_block.strip("\n"))
                out_lines.append("")
                inserted_auth = True
            out_lines.append(line)
            if line.strip().startswith("format = "):
                out_lines.append('auth = "bench_s3"')
        rendered = "\n".join(out_lines) + "\n"

    return rendered


def run_workspace_check(
    workspace_file: Path,
    *,
    goose_bin: str | Path | None = None,
    online: bool = False,
) -> dict[str, object]:
    """Run `goose workspace check -w <Goosefile.toml>` and fail fast on schema/auth errors."""
    binary = str(goose_bin) if goose_bin else shutil.which("goose")
    if not binary:
        raise FileNotFoundError("goose binary not found on PATH; pass --goose-bin to run workspace check")
    cmd = [binary, "workspace", "check", "-w", str(workspace_file)]
    if online:
        cmd.append("--online")
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"`{' '.join(cmd)}` failed (rc={proc.returncode}):\n{proc.stderr.strip() or proc.stdout.strip()}"
        )
    return {
        "command": cmd,
        "returncode": proc.returncode,
        "stdout": proc.stdout.strip(),
    }


def materialize_and_check_workspace(
    suite: str,
    data_uri: str | Path,
    out_path: Path,
    *,
    fmt: str = "parquet",
    region: str = "us-east-1",
    s3_scope: str | None = None,
    goose_bin: str | Path | None = None,
    check_online: bool = False,
    require_check: bool = False,
) -> tuple[Path, dict[str, object] | None]:
    """Write a rendered benchmark Goosefile.toml and validate it with `goose workspace check`."""
    content = render_workspace_toml(
        suite,
        data_uri,
        fmt=fmt,
        region=region,
        s3_scope=s3_scope,
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(content)

    binary = str(goose_bin) if goose_bin else shutil.which("goose")
    if binary:
        check_res = run_workspace_check(out_path, goose_bin=binary, online=check_online)
        return out_path, check_res
    if require_check:
        raise FileNotFoundError("goose binary not found; cannot satisfy required `goose workspace check`")
    return out_path, None
