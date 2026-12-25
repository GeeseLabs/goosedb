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

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::parse_json;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::decode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk;

#[test]
fn sparse_take_repacks_only_selected_values_in_requested_order() {
    let mut builder = VariantVectorBuilder::with_capacity(64);
    let padding = "p".repeat(2048);
    for row in 0..64 {
        let value = parse_json(&format!(r#"{{"row":{row},"pad":"{padding}"}}"#)).unwrap();
        builder.try_append_value(&value).unwrap();
    }
    let source = Vector::Flat(builder.finish());
    let taken = source.take(&[57, 3]);
    assert_eq!(taken.get_scalar(0), source.get_scalar(57));
    assert_eq!(taken.get_scalar(1), source.get_scalar(3));
    let Vector::Flat(FlatVector::Variant { arena, .. }) = &taken else {
        panic!("expected FlatVector::Variant");
    };
    assert!(
        arena.len() < 8 * 1024,
        "sparse arena retained {} bytes",
        arena.len()
    );
}

fn variant_batch() -> RowVector {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, true)]));
    let column = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Null(DataType::Variant),
            ScalarValue::Variant(parse_json("null").unwrap()),
            ScalarValue::Variant(parse_json(r#"{"v":[1,2]}"#).unwrap()),
        ],
    )
    .unwrap();
    RowVector::new(schema, vec![column]).unwrap()
}

#[test]
fn wire_round_trip_distinguishes_sql_null_from_json_null() {
    let batch = variant_batch();
    let wire = encode_row_vector_chunk(std::slice::from_ref(&batch));
    assert_eq!(decode_row_vector_chunk(&wire).unwrap(), [batch]);
}

#[test]
fn wire_decoder_rejects_a_damaged_variant_chunk() {
    let mut wire = encode_row_vector_chunk(&[variant_batch()]);
    *wire.last_mut().unwrap() ^= 0xff;
    let err = decode_row_vector_chunk(&wire).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn fallible_variant_append_returns_error_under_tight_eval_budget() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_vector::ConcreteFlatVectorBuilder;
    use goose_vector::VectorError;
    use goose_vector::concrete::VariantBuilderAdapter;
    use goose_vector::eval_memory::EvalMemoryScope;
    use goose_vector::eval_memory::EvalMemoryTracker;

    struct Budget {
        limit: usize,
        used: AtomicUsize,
    }
    impl EvalMemoryTracker for Budget {
        fn try_reserve(&self, bytes: usize) -> exn::Result<(), VectorError> {
            let prev = self.used.fetch_add(bytes, Ordering::Relaxed);
            if prev.saturating_add(bytes) > self.limit {
                self.used.fetch_sub(bytes, Ordering::Relaxed);
                exn::bail!(VectorError::new(
                    ErrorCode::MemoryLimitExceeded,
                    "tight test budget"
                ));
            }
            Ok(())
        }
        fn release(&self, bytes: usize) {
            self.used.fetch_sub(bytes, Ordering::Relaxed);
        }
    }

    let payload = parse_json(&format!(r#"{{"pad":"{}"}}"#, "x".repeat(4096))).unwrap();
    let tracker = Arc::new(Budget {
        limit: 256,
        used: AtomicUsize::new(0),
    });
    let _scope = EvalMemoryScope::enter(Arc::clone(&tracker) as Arc<dyn EvalMemoryTracker>);
    let mut builder = VariantVectorBuilder::try_with_capacity(2).unwrap();
    let err = builder.try_append_value(&payload).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    drop(builder);
    drop(_scope);
    assert_eq!(tracker.used.load(Ordering::Relaxed), 0);

    // Also verify VariantBuilderAdapter exposes fallible try_append + try_finish.
    let mut adapter = VariantBuilderAdapter::with_capacity(2);
    adapter.try_append(payload.as_ref()).unwrap();
    let flat = adapter.try_finish().unwrap();
    assert_eq!(flat.len(), 1);
}
