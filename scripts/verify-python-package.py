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

"""Check the archive layout and metadata before installation or publication."""

import re
import sys
import tarfile
import zipfile
from email import message_from_bytes
from pathlib import Path


def _is_optional_extra(requirement):
    if ";" not in requirement:
        return False
    _, marker = requirement.split(";", 1)
    if re.search(r"\bor\b", marker):
        return False
    return re.search(r'\bextra\s*==\s*[\'"][^\'"]+[\'"]', marker) is not None


def verify_wheel(path):
    _, python_tag, abi, platform = path.stem.rsplit("-", 3)
    if (python_tag, abi) != ("py3", "none") or platform == "any":
        raise ValueError(f"Expected a py3-none platform wheel: {path.name}")
    library = {
        "darwin": "libgoose_dataframe.dylib",
        "win32": "libgoose_dataframe.dll",
    }.get(sys.platform, "libgoose_dataframe.so")
    with zipfile.ZipFile(path) as wheel:
        names = wheel.namelist()
        if f"pygoose/_lib/{library}" not in names or any(".data/purelib/" in n for n in names):
            raise ValueError(f"Invalid platform library layout in {path.name}")
        (metadata_path,) = [n for n in names if n.endswith(".dist-info/WHEEL")]
        metadata = message_from_bytes(wheel.read(metadata_path))
        if metadata["Root-Is-Purelib"] != "false" or f"py3-none-{platform}" not in metadata.get_all("Tag", []):
            raise ValueError(f"Wheel metadata does not match {path.name}")
        package = message_from_bytes(wheel.read(metadata_path.removesuffix("WHEEL") + "METADATA"))
        runtime_deps = [
            dep for dep in (package.get_all("Requires-Dist") or [])
            if not _is_optional_extra(dep)
        ]
        if runtime_deps:
            raise ValueError(
                f"Goose must install without Python runtime dependencies: {runtime_deps}"
            )


def verify_sdist(path):
    with tarfile.open(path, "r:gz") as archive:
        names = archive.getnames()
        if not any(n.endswith("/src/pygoose/__init__.py") for n in names):
            raise ValueError("Missing Python source in distribution")
        if any("/_lib/" in n or n.endswith((".so", ".dylib", ".dll")) or ".so." in n for n in names):
            raise ValueError("Source distribution contains a native library")


if __name__ == "__main__":
    package_path = Path(sys.argv[1])
    if package_path.suffix == ".whl":
        verify_wheel(package_path)
    else:
        verify_sdist(package_path)
