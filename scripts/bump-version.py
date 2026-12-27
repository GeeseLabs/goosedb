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

"""Single-source-of-truth release version bumper and consistency guard for GooseDB."""

from __future__ import annotations

import argparse
import json
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

SEMVER_RE = re.compile(
    r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-([0-9A-Za-z.-]+))?"
)
PRERELEASE_RE = re.compile(
    r"(alpha|a|beta|b|rc|c|pre|preview|dev)\.?(\d+)",
    re.IGNORECASE,
)
PEP440_LABEL_MAP = {
    "alpha": "a",
    "a": "a",
    "beta": "b",
    "b": "b",
    "rc": "rc",
    "c": "rc",
    "pre": "rc",
    "preview": "rc",
    "dev": ".dev",
}

TOML_SECTION_RE = re.compile(r"^\s*\[{1,2}\s*([^\]]+?)\s*\]{1,2}\s*(?:#.*)?$")
TOML_VERSION_LINE_RE = re.compile(
    r"""^(\s*version\s*=\s*)(["'])([^"']+)(\2)(\s*(?:#.*)?)$"""
)
TOML_INLINE_VERSION_RE = re.compile(
    r"""(\bversion\s*=\s*)(["'])([^"']+)(\2)"""
)
TOML_DEP_ASSIGN_RE = re.compile(r"^(\s*)([A-Za-z0-9_-]+)(\s*=\s*\{.*)$")
PY_VERSION_LINE_RE = re.compile(
    r"""^(version\s*=\s*)(["'])([^"']+)(\2)(\s*(?:#.*)?)$"""
)
JSON_VERSION_LINE_RE = re.compile(
    r'^(\s*"version"\s*:\s*")([^"]+)("\s*,?\s*)$'
)
LOCK_NAME_RE = re.compile(r'^name\s*=\s*"([^"]+)"\s*$')
LOCK_VERSION_RE = re.compile(r'^(version\s*=\s*")([^"]+)("\s*)$')
LOCK_SOURCE_RE = re.compile(r"^source\s*=")


@dataclass(frozen=True)
class ParsedVersion:
    semver: str
    major: str
    minor: str
    patch: str
    prerelease: str | None
    pep440: str
    is_prerelease: bool


@dataclass(frozen=True)
class FieldTransition:
    path: str
    field: str
    current: str
    expected: str

    @property
    def changed(self) -> bool:
        return self.current != self.expected


def parse_version(raw: str) -> ParsedVersion:
    """Parse a SemVer version or v-prefixed release tag and derive its PEP 440 form."""
    if not raw:
        raise ValueError("Version must not be empty.")
    version = raw[1:] if raw.startswith("v") else raw
    match = SEMVER_RE.fullmatch(version)
    if not match:
        raise ValueError(
            f"Version {raw!r} is not a valid semantic version (X.Y.Z[-pre])."
        )
    major, minor, patch, pre = match.groups()
    base = f"{major}.{minor}.{patch}"
    if pre is None:
        return ParsedVersion(
            semver=version,
            major=major,
            minor=minor,
            patch=patch,
            prerelease=None,
            pep440=base,
            is_prerelease=False,
        )
    pre_match = PRERELEASE_RE.fullmatch(pre)
    if not pre_match:
        raise ValueError(
            f"Prerelease version {raw!r} cannot be normalized to canonical PEP 440 "
            "(supported forms: -alpha.N, -beta.N, -rcN, -rc.N, -dev.N)."
        )
    label, number = pre_match.groups()
    if "." in pre and len(number) > 1 and number.startswith("0"):
        raise ValueError(
            f"Prerelease numeric identifier in {raw!r} must not have leading zeros."
        )
    pep440 = f"{base}{PEP440_LABEL_MAP[label.lower()]}{int(number)}"
    return ParsedVersion(
        semver=version,
        major=major,
        minor=minor,
        patch=patch,
        prerelease=pre,
        pep440=pep440,
        is_prerelease=True,
    )


def _split_line_ending(line: str) -> tuple[str, str]:
    if line.endswith("\r\n"):
        return line[:-2], "\r\n"
    if line.endswith("\n"):
        return line[:-1], "\n"
    return line, ""


def _yaml_scalar_regex(key: str) -> re.Pattern[str]:
    return re.compile(
        rf"^({re.escape(key)}:\s*)"
        r'(?:(")([^"\n]*)(")|(\')([^\'\n]*)(\')|([^\'"#\n]*?[^\s\'"#\n]))'
        r"(\s*(?:#.*)?)$"
    )


def _read_yaml_scalar(text: str, key: str) -> str:
    pattern = _yaml_scalar_regex(key)
    for raw_line in text.splitlines():
        match = pattern.match(raw_line)
        if match:
            for idx in (3, 6, 8):
                val = match.group(idx)
                if val is not None:
                    return val.strip()
    return "<missing>"


def _replace_yaml_scalar(text: str, key: str, new_value: str, rel_path: str) -> str:
    pattern = _yaml_scalar_regex(key)
    lines = text.splitlines(keepends=True)
    replaced = False
    for i, raw_line in enumerate(lines):
        body, eol = _split_line_ending(raw_line)
        match = pattern.match(body)
        if match:
            prefix = match.group(1)
            suffix = match.group(9)
            if match.group(2) is not None:
                quote = '"'
            elif match.group(5) is not None:
                quote = "'"
            else:
                quote = ""
            lines[i] = f"{prefix}{quote}{new_value}{quote}{suffix}{eol}"
            replaced = True
            break
    if not replaced:
        raise ValueError(f"Could not find top-level YAML key '{key}' in {rel_path}")
    return "".join(lines)


def _local_workspace_dep_names(cargo_data: dict) -> list[str]:
    deps = cargo_data.get("workspace", {}).get("dependencies", {})
    names = []
    for dep_name, dep_spec in deps.items():
        if (
            isinstance(dep_spec, dict)
            and (dep_name == "goosedb" or dep_name.startswith("goose-"))
            and "path" in dep_spec
            and "version" in dep_spec
        ):
            names.append(dep_name)
    return names


def _workspace_inherited_package_names(root: Path, cargo_data: dict) -> list[str]:
    workspace = cargo_data.get("workspace", {})
    member_patterns = workspace.get("members", [])
    exclude_patterns = workspace.get("exclude", [])
    excluded: set[Path] = set()
    for pat in exclude_patterns:
        for match in root.glob(pat):
            excluded.add(match.resolve())

    names: list[str] = []
    seen_dirs: set[Path] = set()
    for pat in member_patterns:
        candidates = sorted(root.glob(pat)) if any(c in pat for c in "*?[") else [root / pat]
        for member_dir in candidates:
            resolved = member_dir.resolve()
            if resolved in excluded or resolved in seen_dirs:
                continue
            seen_dirs.add(resolved)
            manifest = member_dir / "Cargo.toml"
            if not manifest.is_file():
                continue
            member_data = tomllib.loads(manifest.read_text(encoding="utf-8"))
            pkg = member_data.get("package", {})
            pkg_name = pkg.get("name")
            pkg_version = pkg.get("version")
            if pkg_name and pkg_version == {"workspace": True}:
                names.append(pkg_name)
    return sorted(names)


def _update_toml_section_version(
    text: str, section: str, new_value: str, rel_path: str
) -> str:
    lines = text.splitlines(keepends=True)
    current_section: str | None = None
    replaced = False
    for i, raw_line in enumerate(lines):
        body, eol = _split_line_ending(raw_line)
        sec_match = TOML_SECTION_RE.match(body)
        if sec_match:
            current_section = sec_match.group(1)
            continue
        if current_section == section:
            ver_match = TOML_VERSION_LINE_RE.match(body)
            if ver_match:
                lines[i] = (
                    f"{ver_match.group(1)}{ver_match.group(2)}"
                    f"{new_value}{ver_match.group(4)}{ver_match.group(5)}{eol}"
                )
                replaced = True
                break
    if not replaced:
        raise ValueError(f"Could not find [{section}].version in {rel_path}")
    return "".join(lines)


def _update_cargo_toml(text: str, local_deps: set[str], new_semver: str) -> str:
    lines = text.splitlines(keepends=True)
    current_section: str | None = None
    active_inline_dep: str | None = None
    inline_brace_depth = 0
    updated_pkg = False
    updated_deps: set[str] = set()

    for i, raw_line in enumerate(lines):
        body, eol = _split_line_ending(raw_line)
        if active_inline_dep is None:
            sec_match = TOML_SECTION_RE.match(body)
            if sec_match:
                current_section = sec_match.group(1)
                continue

        if current_section == "workspace.package":
            ver_match = TOML_VERSION_LINE_RE.match(body)
            if ver_match and not updated_pkg:
                lines[i] = (
                    f"{ver_match.group(1)}{ver_match.group(2)}"
                    f"{new_semver}{ver_match.group(4)}{ver_match.group(5)}{eol}"
                )
                updated_pkg = True
            continue

        if current_section == "workspace.dependencies":
            if active_inline_dep is not None:
                if TOML_INLINE_VERSION_RE.search(body):
                    new_body = TOML_INLINE_VERSION_RE.sub(
                        lambda m: f"{m.group(1)}{m.group(2)}{new_semver}{m.group(4)}",
                        body,
                        count=1,
                    )
                    lines[i] = f"{new_body}{eol}"
                    updated_deps.add(active_inline_dep)
                inline_brace_depth += body.count("{") - body.count("}")
                if inline_brace_depth <= 0:
                    active_inline_dep = None
                    inline_brace_depth = 0
                continue

            dep_match = TOML_DEP_ASSIGN_RE.match(body)
            if dep_match and dep_match.group(2) in local_deps:
                dep_name = dep_match.group(2)
                if TOML_INLINE_VERSION_RE.search(body):
                    new_body = TOML_INLINE_VERSION_RE.sub(
                        lambda m: f"{m.group(1)}{m.group(2)}{new_semver}{m.group(4)}",
                        body,
                        count=1,
                    )
                    lines[i] = f"{new_body}{eol}"
                    updated_deps.add(dep_name)
                depth = body.count("{") - body.count("}")
                if depth > 0:
                    active_inline_dep = dep_name
                    inline_brace_depth = depth
            continue

        if (
            current_section is not None
            and current_section.startswith("workspace.dependencies.")
        ):
            dep_name = current_section.removeprefix("workspace.dependencies.")
            if dep_name in local_deps:
                ver_match = TOML_VERSION_LINE_RE.match(body)
                if ver_match:
                    lines[i] = (
                        f"{ver_match.group(1)}{ver_match.group(2)}"
                        f"{new_semver}{ver_match.group(4)}{ver_match.group(5)}{eol}"
                    )
                    updated_deps.add(dep_name)

    if not updated_pkg:
        raise ValueError("Could not update [workspace.package].version in Cargo.toml")
    missing_deps = sorted(local_deps - updated_deps)
    if missing_deps:
        raise ValueError(
            f"Could not update workspace dependency versions in Cargo.toml: {', '.join(missing_deps)}"
        )
    return "".join(lines)


def _update_cargo_lock(
    text: str, workspace_pkgs: set[str], new_semver: str
) -> str:
    lines = text.splitlines(keepends=True)
    updated_pkgs: set[str] = set()

    def flush_block(
        pkg_name: str | None,
        ver_idx: int | None,
        has_source: bool,
    ) -> None:
        if (
            pkg_name is not None
            and not has_source
            and pkg_name in workspace_pkgs
            and ver_idx is not None
        ):
            body, eol = _split_line_ending(lines[ver_idx])
            match = LOCK_VERSION_RE.match(body)
            if not match:
                raise ValueError(
                    f"Unexpected version line format for {pkg_name} in Cargo.lock"
                )
            lines[ver_idx] = f"{match.group(1)}{new_semver}{match.group(3)}{eol}"
            updated_pkgs.add(pkg_name)

    in_pkg = False
    pkg_name: str | None = None
    ver_idx: int | None = None
    has_source = False

    for i, raw_line in enumerate(lines):
        stripped = raw_line.strip()
        if stripped == "[[package]]":
            if in_pkg:
                flush_block(pkg_name, ver_idx, has_source)
            in_pkg = True
            pkg_name = None
            ver_idx = None
            has_source = False
            continue
        if not in_pkg:
            continue
        if stripped.startswith("[") and stripped.endswith("]"):
            flush_block(pkg_name, ver_idx, has_source)
            in_pkg = False
            pkg_name = None
            ver_idx = None
            has_source = False
            continue
        if pkg_name is None:
            m_name = LOCK_NAME_RE.match(stripped)
            if m_name:
                pkg_name = m_name.group(1)
                continue
        if ver_idx is None and LOCK_VERSION_RE.match(stripped):
            ver_idx = i
            continue
        if LOCK_SOURCE_RE.match(stripped):
            has_source = True

    if in_pkg:
        flush_block(pkg_name, ver_idx, has_source)

    missing = sorted(workspace_pkgs - updated_pkgs)
    if missing:
        raise ValueError(
            f"Workspace crates missing from Cargo.lock: {', '.join(missing)}"
        )
    return "".join(lines)


def _update_package_json(text: str, new_semver: str, rel_path: str) -> str:
    lines = text.splitlines(keepends=True)
    brace_depth = 0
    replaced = False
    for i, raw_line in enumerate(lines):
        body, eol = _split_line_ending(raw_line)
        if brace_depth == 1:
            match = JSON_VERSION_LINE_RE.match(body)
            if match:
                lines[i] = f"{match.group(1)}{new_semver}{match.group(3)}{eol}"
                replaced = True
                break
        brace_depth += body.count("{") - body.count("}")
    if not replaced:
        raise ValueError(f'Could not find top-level "version" in {rel_path}')
    return "".join(lines)


def _update_package_lock_json(text: str, new_semver: str, rel_path: str) -> str:
    lines = text.splitlines(keepends=True)
    brace_depth = 0
    in_packages = False
    in_root_pkg = False
    updated_top = False
    updated_root_pkg = False

    for i, raw_line in enumerate(lines):
        body, eol = _split_line_ending(raw_line)
        stripped = body.strip()
        if brace_depth == 1:
            if not updated_top:
                match = JSON_VERSION_LINE_RE.match(body)
                if match:
                    lines[i] = f"{match.group(1)}{new_semver}{match.group(3)}{eol}"
                    updated_top = True
            if re.match(r'^"packages"\s*:\s*\{', stripped):
                in_packages = True
        elif in_packages and brace_depth == 2:
            if re.match(r'^""\s*:\s*\{', stripped):
                in_root_pkg = True
        elif in_root_pkg and brace_depth == 3 and not updated_root_pkg:
            match = JSON_VERSION_LINE_RE.match(body)
            if match:
                lines[i] = f"{match.group(1)}{new_semver}{match.group(3)}{eol}"
                updated_root_pkg = True

        brace_depth += body.count("{") - body.count("}")
        if in_root_pkg and brace_depth < 3:
            in_root_pkg = False
        if in_packages and brace_depth < 2:
            in_packages = False
        if updated_top and updated_root_pkg:
            break

    if not updated_top or not updated_root_pkg:
        raise ValueError(
            f'Could not update root package "version" fields in {rel_path}'
        )
    return "".join(lines)


def _read_c_macro(text: str, macro: str) -> str:
    match = re.search(rf"^#define\s+{re.escape(macro)}\s+(.+?)\s*$", text, re.MULTILINE)
    return match.group(1) if match else "<missing>"


def _update_goose_header(text: str, target: ParsedVersion, rel_path: str) -> str:
    expected_macros = {
        "GOOSE_VERSION_MAJOR": target.major,
        "GOOSE_VERSION_MINOR": target.minor,
        "GOOSE_VERSION_PATCH": target.patch,
        "GOOSE_VERSION_STRING": f'"{target.semver}"',
    }
    lines = text.splitlines(keepends=True)
    updated: set[str] = set()
    for i, raw_line in enumerate(lines):
        body, eol = _split_line_ending(raw_line)
        for macro, expected in expected_macros.items():
            match = re.match(
                rf"^(#define\s+{re.escape(macro)}\s+)(.+?)(\s*)$", body
            )
            if match:
                lines[i] = f"{match.group(1)}{expected}{match.group(3)}{eol}"
                updated.add(macro)
                break
    missing = [m for m in expected_macros if m not in updated]
    if missing:
        raise ValueError(
            f"Could not update C header macros in {rel_path}: {', '.join(missing)}"
        )
    return "".join(lines)


def _read_py_version(text: str) -> str:
    for raw_line in text.splitlines():
        match = PY_VERSION_LINE_RE.match(raw_line)
        if match:
            return match.group(3)
    return "<missing>"


def _update_py_version(text: str, new_pep440: str, rel_path: str) -> str:
    lines = text.splitlines(keepends=True)
    for i, raw_line in enumerate(lines):
        body, eol = _split_line_ending(raw_line)
        match = PY_VERSION_LINE_RE.match(body)
        if match:
            lines[i] = (
                f"{match.group(1)}{match.group(2)}"
                f"{new_pep440}{match.group(4)}{match.group(5)}{eol}"
            )
            return "".join(lines)
    raise ValueError(f"Could not find version assignment in {rel_path}")


def collect_transitions(root: Path, target: ParsedVersion) -> list[FieldTransition]:
    """Read all versioned manifests and lockfiles and compare them to target."""
    transitions: list[FieldTransition] = []

    cargo_path = root / "Cargo.toml"
    cargo_data = tomllib.loads(cargo_path.read_text(encoding="utf-8"))
    transitions.append(
        FieldTransition(
            "Cargo.toml",
            "[workspace.package].version",
            cargo_data["workspace"]["package"]["version"],
            target.semver,
        )
    )
    for dep_name in _local_workspace_dep_names(cargo_data):
        dep_ver = cargo_data["workspace"]["dependencies"][dep_name]["version"]
        transitions.append(
            FieldTransition(
                "Cargo.toml",
                f"[workspace.dependencies].{dep_name}.version",
                dep_ver,
                target.semver,
            )
        )

    workspace_pkgs = _workspace_inherited_package_names(root, cargo_data)
    lock_path = root / "Cargo.lock"
    lock_data = tomllib.loads(lock_path.read_text(encoding="utf-8"))
    local_lock_versions = {
        pkg["name"]: pkg["version"]
        for pkg in lock_data.get("package", [])
        if "source" not in pkg
    }
    for pkg_name in workspace_pkgs:
        transitions.append(
            FieldTransition(
                "Cargo.lock",
                f"package[{pkg_name}].version",
                local_lock_versions.get(pkg_name, "<missing>"),
                target.semver,
            )
        )

    console_pkg_path = root / "console/package.json"
    console_pkg = json.loads(console_pkg_path.read_text(encoding="utf-8"))
    transitions.append(
        FieldTransition(
            "console/package.json",
            "version",
            str(console_pkg.get("version", "<missing>")),
            target.semver,
        )
    )

    console_lock_path = root / "console/package-lock.json"
    if console_lock_path.is_file():
        console_lock = json.loads(console_lock_path.read_text(encoding="utf-8"))
        transitions.append(
            FieldTransition(
                "console/package-lock.json",
                "version",
                str(console_lock.get("version", "<missing>")),
                target.semver,
            )
        )
        root_pkg = console_lock.get("packages", {}).get("", {})
        transitions.append(
            FieldTransition(
                "console/package-lock.json",
                'packages[""].version',
                str(root_pkg.get("version", "<missing>")),
                target.semver,
            )
        )

    chart_path = root / "deploy/helm/goosedb/Chart.yaml"
    chart_text = chart_path.read_text(encoding="utf-8")
    transitions.append(
        FieldTransition(
            "deploy/helm/goosedb/Chart.yaml",
            "version",
            _read_yaml_scalar(chart_text, "version"),
            target.semver,
        )
    )
    transitions.append(
        FieldTransition(
            "deploy/helm/goosedb/Chart.yaml",
            "appVersion",
            _read_yaml_scalar(chart_text, "appVersion"),
            f"v{target.semver}",
        )
    )

    dbt_project_path = root / "python/dbt-goosedb/dbt/include/goosedb/dbt_project.yml"
    dbt_project_text = dbt_project_path.read_text(encoding="utf-8")
    transitions.append(
        FieldTransition(
            "python/dbt-goosedb/dbt/include/goosedb/dbt_project.yml",
            "version",
            _read_yaml_scalar(dbt_project_text, "version"),
            target.semver,
        )
    )

    header_path = root / "crates/goose-dataframe/include/goose.h"
    header_text = header_path.read_text(encoding="utf-8")
    for macro, expected in (
        ("GOOSE_VERSION_MAJOR", target.major),
        ("GOOSE_VERSION_MINOR", target.minor),
        ("GOOSE_VERSION_PATCH", target.patch),
        ("GOOSE_VERSION_STRING", f'"{target.semver}"'),
    ):
        transitions.append(
            FieldTransition(
                "crates/goose-dataframe/include/goose.h",
                macro,
                _read_c_macro(header_text, macro),
                expected,
            )
        )

    py_pyproject_path = root / "python/pyproject.toml"
    py_pyproject = tomllib.loads(py_pyproject_path.read_text(encoding="utf-8"))
    transitions.append(
        FieldTransition(
            "python/pyproject.toml",
            "[project].version",
            py_pyproject["project"]["version"],
            target.pep440,
        )
    )

    dbt_pyproject_path = root / "python/dbt-goosedb/pyproject.toml"
    dbt_pyproject = tomllib.loads(dbt_pyproject_path.read_text(encoding="utf-8"))
    transitions.append(
        FieldTransition(
            "python/dbt-goosedb/pyproject.toml",
            "[project].version",
            dbt_pyproject["project"]["version"],
            target.pep440,
        )
    )

    dbt_ver_path = root / "python/dbt-goosedb/dbt/adapters/goosedb/__version__.py"
    dbt_ver_text = dbt_ver_path.read_text(encoding="utf-8")
    transitions.append(
        FieldTransition(
            "python/dbt-goosedb/dbt/adapters/goosedb/__version__.py",
            "version",
            _read_py_version(dbt_ver_text),
            target.pep440,
        )
    )

    return transitions


def infer_current_version(root: Path) -> ParsedVersion:
    cargo_data = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    raw = cargo_data["workspace"]["package"]["version"]
    return parse_version(raw)


def apply_bump(root: Path, target: ParsedVersion) -> list[FieldTransition]:
    """Deterministically update all manifests and lockfiles to target, then verify."""
    before = collect_transitions(root, target)

    cargo_path = root / "Cargo.toml"
    cargo_text = cargo_path.read_text(encoding="utf-8")
    cargo_data = tomllib.loads(cargo_text)
    local_deps = set(_local_workspace_dep_names(cargo_data))
    workspace_pkgs = set(_workspace_inherited_package_names(root, cargo_data))

    planned_writes: list[tuple[Path, str]] = []

    new_cargo = _update_cargo_toml(cargo_text, local_deps, target.semver)
    tomllib.loads(new_cargo)
    planned_writes.append((cargo_path, new_cargo))

    lock_path = root / "Cargo.lock"
    new_lock = _update_cargo_lock(
        lock_path.read_text(encoding="utf-8"), workspace_pkgs, target.semver
    )
    tomllib.loads(new_lock)
    planned_writes.append((lock_path, new_lock))

    console_pkg_path = root / "console/package.json"
    new_console_pkg = _update_package_json(
        console_pkg_path.read_text(encoding="utf-8"),
        target.semver,
        "console/package.json",
    )
    json.loads(new_console_pkg)
    planned_writes.append((console_pkg_path, new_console_pkg))

    console_lock_path = root / "console/package-lock.json"
    if console_lock_path.is_file():
        new_console_lock = _update_package_lock_json(
            console_lock_path.read_text(encoding="utf-8"),
            target.semver,
            "console/package-lock.json",
        )
        json.loads(new_console_lock)
        planned_writes.append((console_lock_path, new_console_lock))

    chart_path = root / "deploy/helm/goosedb/Chart.yaml"
    new_chart = _replace_yaml_scalar(
        chart_path.read_text(encoding="utf-8"),
        "version",
        target.semver,
        "deploy/helm/goosedb/Chart.yaml",
    )
    new_chart = _replace_yaml_scalar(
        new_chart,
        "appVersion",
        f"v{target.semver}",
        "deploy/helm/goosedb/Chart.yaml",
    )
    planned_writes.append((chart_path, new_chart))

    dbt_project_path = root / "python/dbt-goosedb/dbt/include/goosedb/dbt_project.yml"
    new_dbt_project = _replace_yaml_scalar(
        dbt_project_path.read_text(encoding="utf-8"),
        "version",
        target.semver,
        "python/dbt-goosedb/dbt/include/goosedb/dbt_project.yml",
    )
    planned_writes.append((dbt_project_path, new_dbt_project))

    header_path = root / "crates/goose-dataframe/include/goose.h"
    new_header = _update_goose_header(
        header_path.read_text(encoding="utf-8"),
        target,
        "crates/goose-dataframe/include/goose.h",
    )
    planned_writes.append((header_path, new_header))

    py_pyproject_path = root / "python/pyproject.toml"
    new_py_pyproject = _update_toml_section_version(
        py_pyproject_path.read_text(encoding="utf-8"),
        "project",
        target.pep440,
        "python/pyproject.toml",
    )
    tomllib.loads(new_py_pyproject)
    planned_writes.append((py_pyproject_path, new_py_pyproject))

    dbt_pyproject_path = root / "python/dbt-goosedb/pyproject.toml"
    new_dbt_pyproject = _update_toml_section_version(
        dbt_pyproject_path.read_text(encoding="utf-8"),
        "project",
        target.pep440,
        "python/dbt-goosedb/pyproject.toml",
    )
    tomllib.loads(new_dbt_pyproject)
    planned_writes.append((dbt_pyproject_path, new_dbt_pyproject))

    dbt_ver_path = root / "python/dbt-goosedb/dbt/adapters/goosedb/__version__.py"
    new_dbt_ver = _update_py_version(
        dbt_ver_path.read_text(encoding="utf-8"),
        target.pep440,
        "python/dbt-goosedb/dbt/adapters/goosedb/__version__.py",
    )
    planned_writes.append((dbt_ver_path, new_dbt_ver))

    for path, content in planned_writes:
        path.write_text(content, encoding="utf-8")

    after = collect_transitions(root, target)
    mismatched = [t for t in after if t.changed]
    if mismatched:
        details = "\n".join(
            f"  {t.path} {t.field} is {t.current} (expected {t.expected})"
            for t in mismatched
        )
        raise RuntimeError(f"Post-bump verification failed:\n{details}")

    return before


def _write_github_output(path: Path, target: ParsedVersion) -> None:
    is_pre = "true" if target.is_prerelease else "false"
    with path.open("a", encoding="utf-8") as output:
        output.write(f"semver={target.semver}\n")
        output.write(f"pep440_version={target.pep440}\n")
        output.write(f"is_prerelease={is_pre}\n")


def _print_version_metadata(target: ParsedVersion) -> None:
    is_pre = "true" if target.is_prerelease else "false"
    print(f"semver={target.semver}")
    print(f"pep440_version={target.pep440}")
    print(f"is_prerelease={is_pre}")


def _print_transitions(transitions: list[FieldTransition], *, dry_run: bool) -> None:
    prefix = "[dry-run] " if dry_run else ""
    by_file: dict[str, list[FieldTransition]] = {}
    for item in transitions:
        by_file.setdefault(item.path, []).append(item)
    for rel_path, items in by_file.items():
        changed = [i for i in items if i.changed]
        if not changed:
            print(f"{prefix}{rel_path}: unchanged ({items[0].current})")
            continue
        if len(changed) > 4:
            old_vals = sorted({i.current for i in changed})
            new_vals = sorted({i.expected for i in changed})
            print(
                f"{prefix}{rel_path}: {len(changed)} entries "
                f"{', '.join(old_vals)} -> {', '.join(new_vals)}"
            )
            continue
        for item in changed:
            print(
                f"{prefix}{rel_path} {item.field}: {item.current} -> {item.expected}"
            )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Bump or verify GooseDB release versions across Cargo, C ABI, Console, "
            "Helm, Python, and dbt manifests."
        )
    )
    parser.add_argument(
        "version",
        nargs="?",
        help="Target SemVer version or release tag (e.g. 1.0.0-rc.1 or v1.0.0-rc.1).",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--check",
        action="store_true",
        help="Read-only check mode: verify all manifests match VERSION (or each other).",
    )
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview per-file version transitions for VERSION without writing files.",
    )
    parser.add_argument(
        "--github-output",
        type=Path,
        help="Append semver, pep440_version, and is_prerelease to this GitHub Actions output file.",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Repository root directory (defaults to parent of scripts/).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    root = args.root.resolve()

    if args.dry_run and args.github_output is not None:
        parser.error("--github-output cannot be used with --dry-run.")

    try:
        if args.check:
            target = (
                parse_version(args.version)
                if args.version is not None
                else infer_current_version(root)
            )
        else:
            if args.version is None:
                parser.error("VERSION is required unless --check is specified.")
            target = parse_version(args.version)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    if args.check:
        transitions = collect_transitions(root, target)
        mismatched = [t for t in transitions if t.changed]
        if mismatched:
            print(
                f"Version {target.semver} does not match the package manifests:",
                file=sys.stderr,
            )
            for item in mismatched:
                print(
                    f"  {item.path} {item.field} is {item.current} (expected {item.expected})",
                    file=sys.stderr,
                )
            print(
                f"Run 'python3 scripts/bump-version.py {target.semver}' before tagging or publishing.",
                file=sys.stderr,
            )
            return 1
        if args.github_output is not None:
            _write_github_output(args.github_output, target)
        _print_version_metadata(target)
        print(
            f"All manifests and Cargo.lock match {target.semver} "
            f"(PEP 440 {target.pep440})."
        )
        return 0

    if args.dry_run:
        transitions = collect_transitions(root, target)
        _print_version_metadata(target)
        _print_transitions(transitions, dry_run=True)
        return 0

    try:
        transitions = apply_bump(root, target)
    except (ValueError, RuntimeError) as exc:
        print(str(exc), file=sys.stderr)
        return 1

    if args.github_output is not None:
        _write_github_output(args.github_output, target)
    _print_version_metadata(target)
    _print_transitions(transitions, dry_run=False)
    print(
        f"Updated and verified all manifests and Cargo.lock for {target.semver} "
        f"(PEP 440 {target.pep440})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
