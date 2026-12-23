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

"""Commits row-level deletes to a local table, following the Iceberg specification.

Neither engine writes these files through its public API: PyIceberg rewrites data files on
delete, and GooseDB SQL has no DELETE statement. The suite therefore writes the files itself
and checks that both engines return the same remaining rows.
"""

import json
import re
import struct
import uuid
import zlib
from pathlib import Path
from urllib.parse import urlsplit

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
from pyroaring import BitMap

DATA, POSITION_DELETES = 0, 1
ADDED, DELETED = 1, 2
PUFFIN_MAGIC = b"PFA1"
VECTOR_MAGIC = b"\xd1\xd3\x39\x64"


def local_path(location):
    return Path(urlsplit(location).path)


def _read_avro(location):
    with local_path(location).open("rb") as file:
        reader = fastavro.reader(file)
        header = {key: value for key, value in reader.metadata.items() if not key.startswith("avro.")}
        return reader.writer_schema, header, list(reader)


def _write_avro(path, schema, header, records):
    with path.open("wb") as file:
        fastavro.writer(file, schema, records, codec="deflate", metadata=header)


def _position_delete_file(directory, data_file, positions):
    path = directory / f"{uuid.uuid4()}-deletes.parquet"
    schema = pa.schema([
        pa.field("file_path", pa.string(), nullable=False, metadata={"PARQUET:field_id": "2147483546"}),
        pa.field("pos", pa.int64(), nullable=False, metadata={"PARQUET:field_id": "2147483545"}),
    ])
    pq.write_table(pa.table([[data_file] * len(positions), positions], schema=schema), path)
    return path, {"file_format": "PARQUET"}


def _deletion_vector_file(directory, data_file, positions):
    path = directory / f"{uuid.uuid4()}-deletes.puffin"
    # One 32-bit bitmap, keyed by the high half of the positions.
    vector = VECTOR_MAGIC + struct.pack("<qI", 1, 0) + BitMap(positions).serialize()
    blob = struct.pack(">I", len(vector)) + vector + struct.pack(">I", zlib.crc32(vector))
    offset = len(PUFFIN_MAGIC)
    footer = json.dumps({"blobs": [{
        "type": "deletion-vector-v1",
        "fields": [2147483545],
        "snapshot-id": -1,
        "sequence-number": -1,
        "offset": offset,
        "length": len(blob),
        "properties": {"referenced-data-file": data_file, "cardinality": str(len(positions))},
    }]}).encode()
    path.write_bytes(PUFFIN_MAGIC + blob + PUFFIN_MAGIC + footer
                     + struct.pack("<iI", len(footer), 0) + PUFFIN_MAGIC)
    return path, {
        "file_format": "PUFFIN",
        "referenced_data_file": data_file,
        "content_offset": offset,
        "content_size_in_bytes": len(blob),
    }


def commit_row_deletes(metadata_location, deletes):
    """Deletes row positions per data file and returns the location of the new metadata.

    `deletes` maps data file locations to sorted positions. A v2 table receives positional
    delete files and a v3 table deletion vectors.
    """
    metadata = json.loads(local_path(metadata_location).read_text())
    parent = next(snapshot for snapshot in metadata["snapshots"]
                  if snapshot["snapshot-id"] == metadata["current-snapshot-id"])
    snapshot_id = uuid.uuid4().int >> 66
    sequence_number = metadata["last-sequence-number"] + 1
    root = local_path(metadata["location"])
    write_file = _deletion_vector_file if metadata["format-version"] >= 3 else _position_delete_file

    list_schema, list_header, manifests = _read_avro(parent["manifest-list"])
    partitions = {}
    for manifest in manifests:
        if manifest["content"] != DATA:
            continue
        manifest_schema, manifest_header, entries = _read_avro(manifest["manifest_path"])
        for entry in entries:
            if entry["status"] != DELETED:
                partitions[entry["data_file"]["file_path"]] = entry["data_file"]["partition"]

    entries = []
    for data_file, positions in deletes.items():
        path, attributes = write_file(root / "data", data_file, positions)
        entries.append({"status": ADDED, "snapshot_id": snapshot_id, "data_file": attributes | {
            "content": POSITION_DELETES,
            "file_path": path.as_uri(),
            "partition": partitions[data_file],
            "record_count": len(positions),
            "file_size_in_bytes": path.stat().st_size,
        }})
    manifest = root / "metadata" / f"{uuid.uuid4()}-deletes.avro"
    _write_avro(manifest, manifest_schema, manifest_header | {"content": "deletes"}, entries)

    deleted = sum(map(len, deletes.values()))
    manifests.append({
        "manifest_path": manifest.as_uri(),
        "manifest_length": manifest.stat().st_size,
        "partition_spec_id": metadata["default-spec-id"],
        "content": POSITION_DELETES,
        "sequence_number": sequence_number,
        "min_sequence_number": sequence_number,
        "added_snapshot_id": snapshot_id,
        "added_files_count": len(entries),
        "existing_files_count": 0,
        "deleted_files_count": 0,
        "added_rows_count": deleted,
        "existing_rows_count": 0,
        "deleted_rows_count": 0,
    })
    manifest_list = root / "metadata" / f"snap-{snapshot_id}-{uuid.uuid4()}.avro"
    _write_avro(manifest_list, list_schema, list_header | {
        "snapshot-id": str(snapshot_id),
        "parent-snapshot-id": str(parent["snapshot-id"]),
        "sequence-number": str(sequence_number),
    }, manifests)

    timestamp_ms = metadata["last-updated-ms"] + 1
    snapshot = {
        "snapshot-id": snapshot_id,
        "parent-snapshot-id": parent["snapshot-id"],
        "sequence-number": sequence_number,
        "timestamp-ms": timestamp_ms,
        "manifest-list": manifest_list.as_uri(),
        "summary": {"operation": "delete", "added-delete-files": str(len(entries)),
                    "added-position-deletes": str(deleted)},
        "schema-id": metadata["current-schema-id"],
    }
    if metadata["format-version"] >= 3:
        snapshot |= {"first-row-id": metadata["next-row-id"], "added-rows": 0}
    metadata["snapshots"].append(snapshot)
    metadata.setdefault("snapshot-log", []).append(
        {"snapshot-id": snapshot_id, "timestamp-ms": timestamp_ms})
    metadata.setdefault("refs", {})["main"] = {"snapshot-id": snapshot_id, "type": "branch"}
    metadata |= {"current-snapshot-id": snapshot_id, "last-sequence-number": sequence_number,
                 "last-updated-ms": timestamp_ms}
    # Continue the file naming of the table, so that directory discovery finds this version.
    prefix, version, unique = re.fullmatch(
        r"(v?)(\d+)(-.+)?\.metadata\.json", local_path(metadata_location).name).groups()
    number = f"{int(version) + 1:0{len(version)}}"
    suffix = f"-{uuid.uuid4()}" if unique else ""
    target = root / "metadata" / f"{prefix}{number}{suffix}.metadata.json"
    target.write_text(json.dumps(metadata))
    return target.as_uri()
