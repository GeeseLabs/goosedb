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

//! `ALTER TABLE` on table metadata that other writers produced.

use std::path::Path;
use std::path::PathBuf;

use goose_io::IoError;
use goose_io::credentials::StorageCredentials;
use goose_ir::ColumnChange;
use goose_ir::ColumnName;
use goose_ir::ColumnType;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::PartitionTransform;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_ir::TableChange;
use goose_lakehouse::iceberg::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::alter_table;
use serde_json::Value;
use serde_json::json;

const NAME_MAPPING: &str = "schema.name-mapping.default";

struct Table {
    _root: tempfile::TempDir,
    dir: PathBuf,
}

fn version_path(dir: &Path, version: usize) -> PathBuf {
    dir.join(format!("metadata/v{version}.metadata.json"))
}

impl Table {
    /// A table `(id INT NOT NULL, region VARCHAR, ts TIMESTAMP)` partitioned by `region`.
    /// `edit` changes its metadata first.
    fn new(edit: impl FnOnce(&mut Value)) -> Self {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("t");
        IcebergTableWriter::create_empty_table_location(
            dir.to_str().unwrap(),
            &Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("region", DataType::Utf8, true),
                Field::new("ts", DataType::TimestampMicros, true),
            ]),
            &["region".to_owned()],
            2,
            false,
            &StorageCredentials::default(),
        )
        .unwrap();
        let path = version_path(&dir, 1);
        let mut metadata = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        edit(&mut metadata);
        std::fs::write(path, metadata.to_string()).unwrap();
        Self { _root: root, dir }
    }

    fn versions(&self) -> usize {
        (1..)
            .take_while(|version| version_path(&self.dir, *version).exists())
            .count()
    }

    fn metadata(&self) -> Value {
        let path = version_path(&self.dir, self.versions());
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }

    fn alter(&self, change: TableChange) -> exn::Result<bool, IoError> {
        let versions = self.versions();
        let changed = alter_table(
            self.dir.to_str().unwrap(),
            &change,
            &SinkOptions::default(),
            &StorageCredentials::default(),
        );
        // Only an effective change publishes a revision.
        let published = usize::from(*changed.as_ref().unwrap_or(&false));
        assert_eq!(self.versions(), versions + published, "{change:?}");
        changed
    }

    #[track_caller]
    fn fails(&self, change: TableChange, expected: &str) {
        let error = self.alter(change).unwrap_err();
        assert!(error.message.contains(expected), "{error:?}");
    }

    fn current(&self, collection: &str, id: &str, current: &str) -> Value {
        let metadata = self.metadata();
        let items = metadata[collection].as_array().unwrap();
        let found = items.iter().find(|item| item[id] == metadata[current]);
        found.unwrap().clone()
    }
}

fn name(name: &str) -> ColumnName {
    ColumnName {
        name: name.to_owned(),
        quoted: false,
    }
}

fn add(column: &str) -> TableChange {
    TableChange::AddColumn {
        name: name(column),
        ty: ColumnType {
            data_type: DataType::Int32,
            temporal: None,
        },
        comment: None,
        if_not_exists: false,
    }
}

fn drop_column(column: &str) -> TableChange {
    TableChange::DropColumn {
        name: name(column),
        if_exists: false,
    }
}

fn rename(from: &str, to: &str) -> TableChange {
    TableChange::RenameColumn {
        name: name(from),
        new_name: name(to),
    }
}

fn add_partition(column: &str, transform: PartitionTransform) -> TableChange {
    TableChange::AddPartitionField {
        column: name(column),
        transform,
        name: None,
    }
}

/// Files without field IDs find a renamed column under both names, and historical mappings
/// are preserved when a dropped or renamed column's old name is later reused by another field ID.
#[test]
fn name_mappings_follow_column_changes() {
    let table = Table::new(|metadata| {
        let mapping = json!([
            {"field-id": 1, "names": ["id"]},
            {"field-id": 2, "names": ["region"]},
            {"field-id": 3, "names": ["ts"]},
        ]);
        metadata["properties"][NAME_MAPPING] = mapping.to_string().into();
    });
    assert!(table.alter(rename("id", "key")).unwrap());
    assert!(table.alter(drop_column("ts")).unwrap());
    assert!(table.alter(add("ts")).unwrap());
    assert!(table.alter(add("id")).unwrap());
    let metadata = table.metadata();
    let mapping = metadata["properties"][NAME_MAPPING].as_str().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(mapping).unwrap(),
        json!([
            {"field-id": 1, "names": ["id", "key"]},
            {"field-id": 2, "names": ["region"]},
            {"field-id": 3, "names": ["ts"]},
        ])
    );
    let ids: Vec<_> = metadata["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|schema| schema["schema-id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [0, 1, 2, 3, 4], "earlier schemas stay for time travel");
}

#[test]
fn identifier_requires_its_enclosing_struct() {
    let table = Table::new(|metadata| {
        metadata["last-column-id"] = json!(4);
        metadata["schemas"][0]["identifier-field-ids"] = json!([4]);
        metadata["schemas"][0]["fields"][0]["type"] = json!({
            "type": "struct",
            "fields": [{"id": 4, "name": "key", "required": true, "type": "int"}]
        });
    });
    table.fails(drop_column("id"), "identifier");
    table.fails(
        TableChange::AlterColumn {
            name: name("id"),
            change: ColumnChange::DropNotNull,
        },
        "identifier",
    );
}

#[test]
fn definitions_other_writers_added_guard_their_columns() {
    let table = Table::new(|metadata| {
        metadata["schemas"][0]["identifier-field-ids"] = json!([1]);
        metadata["schemas"][0]["fields"][1]["type"] = "uuid".into();
        metadata["sort-orders"] = json!([{
            "order-id": 1,
            "fields": [{
                "transform": "identity",
                "source-id": 3,
                "direction": "asc",
                "null-order": "nulls-first",
            }],
        }]);
        metadata["default-sort-order-id"] = json!(1);
        // This release cannot write such a table, but it can still describe it.
        metadata["properties"]["write.format.default"] = "orc".into();
    });
    table.fails(drop_column("id"), "Cannot drop identifier column 'id'");
    let optional = |change| TableChange::AlterColumn {
        name: name("id"),
        change,
    };
    table.fails(
        optional(ColumnChange::DropNotNull),
        "identifier column 'id'",
    );
    table.fails(drop_column("ts"), "sort order uses it");
    table.fails(drop_column("region"), "partition field 'region' uses it");
    // UUIDs read as text, but the column does not store text.
    let text = TableChange::AlterColumn {
        name: name("region"),
        change: ColumnChange::Type(ColumnType {
            data_type: DataType::Utf8,
            temporal: None,
        }),
    };
    table.fails(text, "from uuid to string");
    table.fails(
        add_partition("region", PartitionTransform::Truncate(4)),
        "does not support column 'region'",
    );
    let comment = ColumnChange::Comment("order".into());
    assert!(table.alter(optional(comment.clone())).unwrap());
    assert!(!table.alter(optional(comment)).unwrap());
    let schema = table.current("schemas", "schema-id", "current-schema-id");
    assert_eq!(schema["identifier-field-ids"], json!([1]));
    assert_eq!(schema["fields"][0]["doc"], "order");
}

#[test]
fn partition_specs_and_ids_are_reused_only_when_identical() {
    let table = Table::new(|_| {});
    let spec = || {
        let spec = table.current("partition-specs", "spec-id", "default-spec-id");
        let fields = spec["fields"].as_array().unwrap().iter();
        let ids = fields.map(|field| field["field-id"].as_i64().unwrap());
        (spec["spec-id"].as_i64().unwrap(), ids.collect::<Vec<_>>())
    };
    assert_eq!(spec(), (0, vec![1000]));
    let steps = [
        (
            add_partition("ts", PartitionTransform::Day),
            (1, vec![1000, 1001]),
        ),
        (
            TableChange::DropPartitionField(name("ts_day")),
            (0, vec![1000]),
        ),
        // The dropped field had the highest ID. A different field gets a new one.
        (
            add_partition("ts", PartitionTransform::Month),
            (2, vec![1000, 1002]),
        ),
        (
            TableChange::DropPartitionField(name("region")),
            (3, vec![1002]),
        ),
        (
            add_partition("region", PartitionTransform::Identity),
            (4, vec![1002, 1000]),
        ),
    ];
    for (change, expected) in steps {
        let step = format!("{change:?}");
        assert!(table.alter(change).unwrap());
        assert_eq!(spec(), expected, "{step}");
    }
    assert_eq!(table.metadata()["last-partition-id"], 1002);
}

#[test]
fn exhausted_ids_publish_nothing() {
    for (counter, change) in [
        ("last-column-id", add("x")),
        (
            "last-partition-id",
            add_partition("ts", PartitionTransform::Day),
        ),
    ] {
        let table = Table::new(|metadata| metadata[counter] = json!(i32::MAX));
        table.fails(change, "overflow");
    }
    let table = Table::new(|metadata| {
        metadata["schemas"][0]["schema-id"] = json!(i32::MAX);
        metadata["current-schema-id"] = json!(i32::MAX);
    });
    table.fails(add("x"), "overflow");
}
