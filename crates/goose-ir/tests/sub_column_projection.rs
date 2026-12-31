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

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::ColumnProjection;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::ScanField;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::memo::PlanMemo;
use goose_ir::next_column_id;
use goose_ir::verify::Phase;

fn bound_field(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field {
        id: next_column_id(),
        qualifier: Some("hits".to_owned()),
        name: name.to_owned(),
        data_type,
        nullable,
    }
}

#[test]
fn scan_fields_schema_verification_display_and_memo_identity() {
    let f_id = bound_field("CounterID", DataType::Int32, false);
    let f_url = bound_field("URL", DataType::Utf8, true);
    let f_bin = bound_field("Payload", DataType::Binary, false);
    let base = Schema::new(vec![f_id.clone(), f_url.clone(), f_bin.clone()]);

    let url_char_id = next_column_id();
    let url_byte_id = next_column_id();
    let bin_valid_id = next_column_id();

    let mut spec = TableScanSpec::new("hits", base.clone());
    spec.scan_fields = vec![
        ScanField {
            col: 0,
            projection: ColumnProjection::Full,
            id: f_id.id,
        },
        ScanField {
            col: 1,
            projection: ColumnProjection::CharLen,
            id: url_char_id,
        },
        ScanField {
            col: 1,
            projection: ColumnProjection::ByteLen,
            id: url_byte_id,
        },
        ScanField {
            col: 2,
            projection: ColumnProjection::IsValid,
            id: bin_valid_id,
        },
    ];
    spec.filters.push(Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: url_byte_id,
            qualifier: Some("hits".to_owned()),
            name: "URL:ByteLen".to_owned(),
            data_type: DataType::Int32,
        }),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int32(0))),
        data_type: DataType::Boolean,
    });

    let projected = spec.try_projected_schema().unwrap();
    assert_eq!(projected.len(), 4);
    assert_eq!(projected.field(0).id, f_id.id);
    assert_eq!(projected.field(0).data_type, DataType::Int32);
    assert!(!projected.field(0).nullable);

    assert_eq!(projected.field(1).id, url_char_id);
    assert_eq!(projected.field(1).data_type, DataType::Int32);
    assert!(projected.field(1).nullable);

    assert_eq!(projected.field(2).id, url_byte_id);
    assert_eq!(projected.field(2).data_type, DataType::Int32);
    assert!(projected.field(2).nullable);

    assert_eq!(projected.field(3).id, bin_valid_id);
    assert_eq!(projected.field(3).data_type, DataType::Boolean);
    assert!(!projected.field(3).nullable);

    let plan = LogicalPlan::TableScan(spec.clone());
    plan.verify(Phase::Optimized).unwrap();

    let rendered = plan.display_tree();
    assert!(
        rendered.contains("projection=[CounterID, URL:CharLen, URL:ByteLen, Payload:IsValid]"),
        "unexpected explain output:\n{rendered}"
    );

    // PlanMemo distinguishes different sub-column projections on the same base table.
    let mut spec_alt = TableScanSpec::new("hits", base);
    spec_alt.projection = Some(vec![0, 1, 2]);
    let mut memo = PlanMemo::new();
    let id1 = memo.intern(&plan);
    let id2 = memo.intern(&LogicalPlan::TableScan(spec_alt));
    assert_ne!(id1, id2);
    assert_eq!(memo.intern(&plan), id1);
}

#[test]
fn scan_fields_reject_invalid_type_unbound_id_duplicate_id_and_oob() {
    let base = Schema::new(vec![
        bound_field("n", DataType::Int64, false),
        bound_field("s", DataType::Utf8, true),
    ]);

    // ByteLen on Int64 is invalid.
    let mut bad_type = TableScanSpec::new("t", base.clone());
    bad_type.scan_fields = vec![ScanField {
        col: 0,
        projection: ColumnProjection::ByteLen,
        id: next_column_id(),
    }];
    assert!(bad_type.try_projected_schema().is_err());

    // Derived sub-column with unbound ColumnId is invalid.
    let mut unbound = TableScanSpec::new("t", base.clone());
    unbound.scan_fields = vec![ScanField {
        col: 1,
        projection: ColumnProjection::CharLen,
        id: ColumnId::UNBOUND,
    }];
    assert!(unbound.try_projected_schema().is_err());

    // Duplicate derived ColumnId is invalid.
    let dup_id = next_column_id();
    let mut dup = TableScanSpec::new("t", base.clone());
    dup.scan_fields = vec![
        ScanField {
            col: 1,
            projection: ColumnProjection::ByteLen,
            id: dup_id,
        },
        ScanField {
            col: 1,
            projection: ColumnProjection::CharLen,
            id: dup_id,
        },
    ];
    assert!(dup.try_projected_schema().is_err());

    // Out-of-bounds base col index is invalid.
    let mut oob = TableScanSpec::new("t", base);
    oob.scan_fields = vec![ScanField {
        col: 99,
        projection: ColumnProjection::IsValid,
        id: next_column_id(),
    }];
    assert!(oob.try_projected_schema().is_err());
}
