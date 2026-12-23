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

use std::sync::Arc;

use arrow_ipc::writer::StreamWriter;
use arrow_schema::DataType as A;
use arrow_schema::Schema as ArrowSchema;
use goose_io::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use goose_io::arrow_ffi::VARIANT_EXTENSION_NAME;
use goose_io::arrow_ipc::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_utils::fault::FailAfterNBytes;
use goose_test_utils::fault::TruncatingReader;
use goose_test_utils::fault::tight_memory_pool;
use goose_test_utils::fault::truncation_cutoffs;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn ipc_parses_variant_extension_with_utf8_view_storage() {
    let field = arrow_schema::Field::new("v", A::Utf8View, true).with_metadata([(
        ARROW_EXTENSION_NAME_KEY.to_owned(),
        VARIANT_EXTENSION_NAME.to_owned(),
    )]);
    let schema = Arc::new(ArrowSchema::new(vec![field]));
    let values = arrow_array::StringViewArray::from(vec![Some(r#"{"n":12}"#), None]);
    let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
    let mut bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut bytes, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    let (schema, rows) = decode_batches_from_arrow_ipc(bytes.as_slice()).unwrap();
    assert_eq!(schema.fields[0].data_type, DataType::Variant);
    assert_eq!(
        rows[0].get_row(0),
        [ScalarValue::Variant(
            goose_ir::variant::parse_json(r#"{"n":12}"#).unwrap()
        )]
    );
    assert_eq!(rows[0].get_row(1), [ScalarValue::Null(DataType::Variant)]);
}

#[test]
fn ipc_preserves_schema_rows_and_empty_streams() {
    let vals = [
        ScalarValue::Null(DataType::Null),
        ScalarValue::UInt64(u64::MAX),
        ScalarValue::Binary(vec![0, 255]),
        ScalarValue::Decimal128(12345, 20, 3),
        ScalarValue::Date32(-14),
        ScalarValue::TimestampMicros(12345),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"n":1}"#).unwrap()),
        ScalarValue::Utf8("héllo".into()),
    ];
    let schema = Schema::new(
        vals.iter()
            .map(|v| Field::new("duplicate", v.data_type(), true))
            .collect(),
    );
    let cols = vals
        .iter()
        .map(|v| {
            Vector::from_scalars(
                &v.data_type(),
                &[v.clone(), ScalarValue::Null(v.data_type())],
            )
            .unwrap()
        })
        .collect();
    let batch = RowVector::new_with_rows(Arc::new(schema.clone()), cols, 2).unwrap();
    let encoded = encode_batches_to_arrow_ipc(&schema, &[batch.clone(), batch.clone()]).unwrap();
    let raw = arrow_ipc::reader::StreamReader::try_new(encoded.as_slice(), None).unwrap();
    assert_eq!(
        raw.schema()
            .field(6)
            .metadata()
            .get(ARROW_EXTENSION_NAME_KEY)
            .unwrap(),
        VARIANT_EXTENSION_NAME
    );
    let (decoded, batches) = decode_batches_from_arrow_ipc(encoded.as_slice()).unwrap();
    assert_eq!(decoded, schema);
    assert_eq!(batches, [batch.clone(), batch]);
    let encoded = encode_batches_to_arrow_ipc(&schema, &[]).unwrap();
    let (decoded, batches) = decode_batches_from_arrow_ipc(encoded.as_slice()).unwrap();
    assert_eq!(decoded, schema);
    assert!(batches.is_empty());
    assert!(decode_batches_from_arrow_ipc(&encoded[..6]).is_err());
}

#[test]
fn ipc_reports_cut_streams_and_never_returns_partial_batches() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let values = [
        ScalarValue::Utf8("goose".into()),
        ScalarValue::Null(DataType::Utf8),
    ];
    let column = Vector::from_scalars(&DataType::Utf8, &values).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    let encoded = encode_batches_to_arrow_ipc(&schema, &[batch.clone(), batch.clone()]).unwrap();
    for cutoff in truncation_cutoffs(encoded.len()) {
        // A stream may end after any whole frame, so a cut on a frame boundary is valid.
        let cut = TruncatingReader::truncate_at(encoded.as_slice(), cutoff).with_max_chunk(7);
        if let Ok((_, batches)) = decode_batches_from_arrow_ipc(cut) {
            assert!(batches.iter().all(|b| *b == batch), "cutoff {cutoff}");
        }
        let kind = std::io::ErrorKind::ConnectionReset;
        let mut failing = TruncatingReader::fail_at(encoded.as_slice(), cutoff, kind, "peer reset");
        let err = decode_batches_from_arrow_ipc(&mut failing).unwrap_err();
        assert!(failing.fault_triggered());
        assert!(err.to_string().contains("peer reset"), "{cutoff}: {err:?}");
    }

    // The budget primitives link against the same `goose-io` build as this crate's tests.
    let budget = FailAfterNBytes::new(encoded.len());
    let mut charge = budget.reservation("Arrow IPC");
    charge.try_grow(encoded.len()).unwrap();
    assert!(charge.try_grow(1).is_err());
    drop(charge);
    budget.assert_clean();
    assert_eq!(tight_memory_pool(1).limit_bytes(), 1);
}
