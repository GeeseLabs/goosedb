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
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_io::GooseFile;
use goose_io::GooseWriteOptions;
use goose_io::SinkWriteMode;
use goose_io::credentials::StorageCredentials;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LengthKind;
use goose_ir::LengthProjection;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

#[test]
fn exec_scan_returns_virtual_length_projections() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("length_projection.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
    ]);
    let ids: Vec<ScalarValue> = (0..10i64).map(ScalarValue::Int64).collect();
    let strings: Vec<ScalarValue> = (0..10i64)
        .map(|i| match i {
            4 => ScalarValue::Null(DataType::Utf8),
            6 => ScalarValue::Utf8("你好世界".into()),
            _ => ScalarValue::Utf8(format!("row-{i}-{}", "x".repeat(i as usize % 4))),
        })
        .collect();
    let columns: Vec<Vector> = vec![
        Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
        Vector::from_scalars(&DataType::Utf8, &strings).unwrap(),
    ];
    let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
    GooseFile::write_batches(
        &path,
        &schema,
        std::slice::from_ref(&batch),
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    let file =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("t".into(), Arc::new(file.open_table("t")));

    let mut spec = TableScanSpec::new("t", schema.clone());
    spec.projection = Some(vec![0]);
    spec.length_projections = vec![
        LengthProjection {
            column: 1,
            kind: LengthKind::Char,
            id: ColumnId::UNBOUND,
        },
        LengthProjection {
            column: 1,
            kind: LengthKind::Byte,
            id: ColumnId::UNBOUND,
        },
    ];
    let plan = PhysicalPlan::Scan { spec };
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let (batches, _) =
        execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    assert_eq!(batches[0].schema.len(), 3);
    assert_eq!(batches[0].schema.fields[0].name, "id");
    assert_eq!(batches[0].schema.fields[1].data_type, DataType::Int32);
    assert_eq!(batches[0].schema.fields[2].data_type, DataType::Int32);
    let mut rows: Vec<Vec<ScalarValue>> = Vec::new();
    for b in &batches {
        let b = b.compact();
        for r in 0..b.num_rows {
            rows.push(
                (0..b.schema.len())
                    .map(|c| b.column(c).get_scalar(r))
                    .collect(),
            );
        }
    }
    assert_eq!(rows.len(), 10);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row[0], ScalarValue::Int64(i as i64));
        if i == 4 {
            assert!(matches!(row[1], ScalarValue::Null(_)));
            assert!(matches!(row[2], ScalarValue::Null(_)));
        } else {
            let text = match &strings[i] {
                ScalarValue::Utf8(s) => s.clone(),
                _ => unreachable!(),
            };
            assert_eq!(row[1], ScalarValue::Int32(text.chars().count() as i32));
            assert_eq!(row[2], ScalarValue::Int32(text.len() as i32));
        }
    }
}
