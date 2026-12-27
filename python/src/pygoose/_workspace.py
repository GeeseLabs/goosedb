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

"""Read workspace text and preserve Goosefile-relative local paths for the embedded ABI."""

from __future__ import annotations

from collections.abc import Mapping
import json
import os
from pathlib import Path


def _normalize_mapping(obj, active: set[int]):
    if isinstance(obj, str):
        if "\x00" in obj:
            raise ValueError("workspace cannot contain NUL")
        return obj
    if isinstance(obj, Mapping):
        obj_id = id(obj)
        if obj_id in active:
            raise ValueError("Circular reference detected in workspace")
        active.add(obj_id)
        try:
            out = {}
            for key, value in obj.items():
                if not isinstance(key, str):
                    raise TypeError("workspace keys must be strings")
                if "\x00" in key:
                    raise ValueError("workspace cannot contain NUL")
                out[key] = _normalize_mapping(value, active)
            return out
        finally:
            active.remove(obj_id)
    if isinstance(obj, (list, tuple)):
        obj_id = id(obj)
        if obj_id in active:
            raise ValueError("Circular reference detected in workspace")
        active.add(obj_id)
        try:
            return [_normalize_mapping(item, active) for item in obj]
        finally:
            active.remove(obj_id)
    return obj


def serialize_workspace_mapping(value: Mapping) -> str:
    """Validate and JSON-serialize a Python workspace mapping."""
    data = _normalize_mapping(value, set())
    if set(data) == {"dsl", "base_dir"}:
        raise ValueError("Invalid workspace keys: 'dsl' and 'base_dir' are reserved")
    text = json.dumps(data, allow_nan=False)
    if "\x00" in text:
        raise ValueError("workspace cannot contain NUL")
    return text


def workspace_source(value):
    """Return the unchanged text and, for files, its parent directory."""
    if isinstance(value, str):
        if not value.strip() or "\n" in value or "\x00" in value:
            return value, None
        first = value.lstrip().split(maxsplit=1)[0].lower()
        if first.startswith(("#", "[", "{", "---", "version", "defaults:", "catalogs:")):
            return value, None
    elif not isinstance(value, os.PathLike):
        raise TypeError("workspace must be a path, Goosefile text, or dict")
    path = Path(value)
    return path.read_text(encoding="utf-8"), path.parent


def embedded_workspace(value):
    if isinstance(value, Mapping):
        return serialize_workspace_mapping(value)
    text, parent = workspace_source(value)
    if parent is None:
        return text
    if "\x00" in text:
        raise ValueError("workspace cannot contain NUL")
    return json.dumps({"dsl": text, "base_dir": str(parent.resolve())})
