// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::iceberg::manifest::read_manifest_file;
use goose_lakehouse::iceberg::manifest::read_manifest_list;
use goose_lakehouse::iceberg::manifest::write_manifest_file_with_version;
use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
use goose_lakehouse::iceberg::metadata::IcebergTableMetadata;
use goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location;
use goose_lakehouse::iceberg::writer::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::PartitionConfig;
use goose_lakehouse::iceberg::writer::PartitionTransform;

use super::test_dir::TestDir;

pub fn build_s3_iceberg_v3(
    bucket: &str,
    prefix: &str,
    rows: &[(i64, &str, i64)],
) -> (String, HashMap<String, Vec<u8>>) {
    let tmp = TestDir::new("iceberg-v3");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let columns = [
        rows.iter().map(|row| ScalarValue::Int64(row.0)).collect(),
        rows.iter()
            .map(|row| ScalarValue::Utf8(row.1.into()))
            .collect(),
        rows.iter().map(|row| ScalarValue::Int64(row.2)).collect(),
    ];
    let batch = super::row_batch(&schema, &columns);
    let part = PartitionConfig {
        source_col: "region".into(),
        partition_field_name: "region".into(),
        transform: PartitionTransform::Identity,
    };
    // Partitions sort alphabetically: 0="eu", 1="us" -> delete row index 1 (id=2, amount=200) via
    // an Iceberg v3 Puffin Roaring64 Deletion Vector!
    IcebergTableWriter::write_table_v3(
        tmp.path(),
        &schema,
        &[batch],
        Some(part),
        1024,
        &[(1, vec![1])],
    )
    .unwrap();

    let s3_root = format!("s3://{bucket}/{prefix}");
    let mut meta = IcebergTableMetadata::load_from_table_dir(tmp.path()).unwrap();
    let orig_loc = meta.location.clone();
    let to_s3 = |raw: &str| -> String {
        let local = resolve_iceberg_path_with_location(tmp.path(), Some(&orig_loc), raw);
        let rel = local
            .strip_prefix(tmp.path())
            .map(Path::to_path_buf)
            .unwrap_or_else(|_| {
                let canon_tmp = std::fs::canonicalize(tmp.path()).unwrap();
                let canon_local = std::fs::canonicalize(&local).unwrap();
                canon_local.strip_prefix(&canon_tmp).unwrap().to_path_buf()
            });
        let rel_str = rel.to_string_lossy().replace('\\', "/");
        format!("{s3_root}/{}", rel_str.trim_start_matches('/'))
    };

    let snap = meta.resolve_snapshot(None).unwrap().unwrap().clone();
    let ml_path =
        resolve_iceberg_path_with_location(tmp.path(), Some(&orig_loc), &snap.manifest_list);
    let mut mlist = read_manifest_list(&ml_path).unwrap();
    for m_entry in &mut mlist {
        let m_path =
            resolve_iceberg_path_with_location(tmp.path(), Some(&orig_loc), &m_entry.manifest_path);
        let mut entries = read_manifest_file(&m_path).unwrap();
        for e in &mut entries {
            e.data_file.file_path = to_s3(&e.data_file.file_path);
            if let Some(ref mut target) = e.data_file.referenced_data_file {
                *target = to_s3(target);
            }
        }
        write_manifest_file_with_version(
            &m_path,
            meta.current_schema().unwrap(),
            meta.active_partition_spec().unwrap(),
            &entries,
            3,
        )
        .unwrap();
        // Rewriting the manifest changes its length, and the list records that
        // length; keep the two consistent or a reader reports a mismatch.
        m_entry.manifest_length = std::fs::metadata(&m_path).unwrap().len() as i64;
        m_entry.manifest_path = to_s3(&m_entry.manifest_path);
    }
    write_manifest_list_with_meta(
        &ml_path,
        &mlist,
        3,
        snap.snapshot_id,
        snap.parent_snapshot_id,
        snap.sequence_number.try_into().unwrap(),
    )
    .unwrap();

    meta.location = s3_root.clone();
    for s in &mut meta.snapshots {
        s.manifest_list = to_s3(&s.manifest_list);
    }
    let meta_json_path = tmp.join("metadata/v1.metadata.json");
    std::fs::write(&meta_json_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();

    let mut objects = HashMap::new();
    collect_dir_into_s3(tmp.path(), tmp.path(), prefix, &mut objects);

    let meta_uri = format!("{s3_root}/metadata/v1.metadata.json");
    (meta_uri, objects)
}

fn collect_dir_into_s3(root: &Path, cur: &Path, prefix: &str, out: &mut HashMap<String, Vec<u8>>) {
    for entry in std::fs::read_dir(cur).unwrap() {
        let entry = entry.unwrap();
        let p = entry.path();
        if p.is_dir() {
            collect_dir_into_s3(root, &p, prefix, out);
        } else if p.is_file() {
            let rel = p
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let key = format!("{prefix}/{rel}");
            out.insert(key, std::fs::read(&p).unwrap());
        }
    }
}
