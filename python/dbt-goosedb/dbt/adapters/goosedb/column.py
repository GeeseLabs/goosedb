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

"""Column types as reported by DESCRIBE and by result schemas."""

import re
from dataclasses import dataclass
from typing import Any, ClassVar, Dict

from dbt.adapters.base.column import Column

_DECIMAL = re.compile(r"(DECIMAL|NUMERIC|DEC)\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)", re.IGNORECASE)
_SIZED_TEXT = re.compile(r"(VARCHAR|CHAR|CHARACTER|CHARACTER VARYING)\s*\(\s*\d+\s*\)", re.IGNORECASE)

# Arrow C data interface formats exposed by the DB-API cursor description.
_ARROW_TYPES = {
    "n": "VARCHAR",
    "b": "BOOLEAN",
    "c": "TINYINT",
    "C": "UINT8",
    "s": "SMALLINT",
    "S": "UINT16",
    "i": "INTEGER",
    "I": "UINT32",
    "l": "BIGINT",
    "L": "UINT64",
    "f": "REAL",
    "g": "DOUBLE",
    "z": "BINARY",
    "Z": "BINARY",
    "vz": "BINARY",
    "u": "VARCHAR",
    "U": "VARCHAR",
    "vu": "VARCHAR",
    "goose.variant_json": "VARIANT",
    "tdD": "DATE",
}


def arrow_type_name(code: str) -> str:
    """Return the SQL type name for an Arrow format string."""
    if code.startswith("ts"):
        return "TIMESTAMP"
    if code.startswith("d:"):
        precision, scale = code[2:].split(",")[:2]
        return f"DECIMAL({precision},{scale})"
    return _ARROW_TYPES.get(code, code)


@dataclass
class GooseDBColumn(Column):
    TYPE_LABELS: ClassVar[Dict[str, str]] = {
        "STRING": "VARCHAR",
        "TEXT": "VARCHAR",
        "INT": "INTEGER",
        "FLOAT": "DOUBLE",
        "TIMESTAMPTZ": "TIMESTAMP",
        "BOOL": "BOOLEAN",
    }
    _INTEGERS: ClassVar[frozenset] = frozenset(
        "tinyint smallint integer int bigint int1 int2 int4 int8 int16 int32 int64 "
        "utinyint usmallint uinteger uint ubigint uint8 uint16 uint32 uint64".split()
    )

    @classmethod
    def create(cls, name, label_or_dtype: str) -> "GooseDBColumn":
        return cls.from_description(name, cls.translate_type(label_or_dtype))

    @classmethod
    def from_description(cls, name: str, raw_data_type: str) -> "GooseDBColumn":
        raw = raw_data_type.strip()
        if match := _DECIMAL.fullmatch(raw):
            dtype, precision, scale = match.groups()
            return cls(name, dtype, None, int(precision), int(scale or 0))
        # GooseDB accepts a text length but does not enforce it.
        if match := _SIZED_TEXT.fullmatch(raw):
            return cls(name, match.group(1))
        return cls(name, raw)

    @property
    def quoted(self) -> str:
        return '"{}"'.format(str(self.column).replace('"', '""'))

    def is_integer(self) -> bool:
        return self.dtype.lower() in self._INTEGERS

    def is_float(self) -> bool:
        return self.dtype.lower() in ("real", "float", "double", "double precision",
                                      "float4", "float8", "float32", "float64")

    def is_numeric(self) -> bool:
        return self.dtype.lower() in ("decimal", "numeric", "dec")

    def is_string(self) -> bool:
        return self.dtype.lower() in ("varchar", "text", "string", "char", "character",
                                      "character varying")

    def can_expand_to(self, other_column: Column) -> bool:
        # Text is unbounded, so there is never a wider text type to move to.
        return False

    @classmethod
    def string_type(cls, size: int) -> str:
        return "VARCHAR"

    @classmethod
    def numeric_type(cls, dtype: str, precision: Any, scale: Any) -> str:
        if precision is None:
            return dtype
        return f"{dtype}({precision},{scale or 0})"
