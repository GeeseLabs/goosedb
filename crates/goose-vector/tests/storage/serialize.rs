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
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::*;

#[test]
fn wire_accepts_null_dictionary_slots_and_normalizes_their_indices() {
    use goose_vector::Bitmap;
    use goose_vector::MutableBitmap;

    let mut valid = MutableBitmap::with_capacity(2);
    valid.push(true);
    valid.push(false);
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            true,
        )])),
        vec![Vector::Dictionary(DictionaryVector {
            indices: vec![0, u32::MAX].into(),
            values: Arc::new(Vector::new_constant(ScalarValue::Int32(7), 1).to_flat()),
            nulls: Some(valid.freeze()),
        })],
    )
    .unwrap();
    let round_trip = decode_row_vector_chunk(&encode_row_vector_chunk(&[batch])).unwrap();
    let Vector::Dictionary(dictionary) = round_trip[0].column(0) else {
        panic!("expected dictionary")
    };
    assert_eq!(dictionary.indices.as_slice(), &[0, 0]);
    assert_eq!(dictionary.nulls.as_ref().map(Bitmap::count_ones), Some(1));
    assert_eq!(
        round_trip[0].get_row(1),
        vec![ScalarValue::Null(DataType::Int32)]
    );
}

#[test]
fn bounded_chunk_rejection_preserves_previously_accepted_frames() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch =
        RowVector::new(schema, vec![Vector::new_constant(ScalarValue::Int64(7), 4)]).unwrap();
    let budget = encode_row_vector_chunk(std::slice::from_ref(&batch)).len() * 5
        + std::mem::size_of::<RowVector>();
    let mut encoder = RowVectorChunkEncoder::default();
    assert!(!encoder.try_push_bounded(&batch, budget - 1).unwrap());
    assert_eq!(encoder.encoded_bytes(), 0);
    assert!(encoder.try_push_bounded(&batch, budget).unwrap());
    assert!(!encoder.try_push_bounded(&batch, budget).unwrap());
    let bytes = encoder.finish();
    assert!(row_vector_chunk_decode_reservation(&bytes).unwrap() <= budget);
    assert_eq!(decode_row_vector_chunk(&bytes).unwrap().len(), 1);
}

#[test]
fn explicit_wire_chunk_compression_codec_roundtrips_without_global_registry() {
    struct PrefixCodec(u8);
    impl WireChunkCompression for PrefixCodec {
        fn compress(&self, raw: &[u8]) -> Option<Vec<u8>> {
            let mut out = Vec::with_capacity(1 + raw.len() / 2);
            out.push(self.0);
            // Shrink repetitive runs by storing `(count, byte)` pairs so outer compression wins.
            let mut i = 0;
            while i < raw.len() {
                let b = raw[i];
                let mut run = 1u8;
                while i + usize::from(run) < raw.len()
                    && raw[i + usize::from(run)] == b
                    && run < u8::MAX
                {
                    run += 1;
                }
                out.push(run);
                out.push(b);
                i += usize::from(run);
            }
            Some(out)
        }
        fn decompress(
            &self,
            src: &[u8],
            uncompressed_len: usize,
        ) -> exn::Result<Vec<u8>, VectorError> {
            let Some((&tag, body)) = src.split_first() else {
                exn::bail!(VectorError::data_corruption("empty codec stream"));
            };
            if tag != self.0 || !body.len().is_multiple_of(2) {
                exn::bail!(VectorError::data_corruption("corrupt codec stream"));
            }
            let mut out = Vec::with_capacity(uncompressed_len);
            for pair in body.as_chunks::<2>().0 {
                out.resize(out.len() + usize::from(pair[0]), pair[1]);
            }
            Ok(out)
        }
    }

    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let batch = RowVector::new(
        schema,
        vec![Vector::new_constant(ScalarValue::Utf8("a".repeat(8192)), 1)],
    )
    .unwrap();
    let mut encoder = RowVectorChunkEncoder::default();
    encoder.try_push(&batch).unwrap();
    let bytes = encoder.finish_with_compression(Some(&PrefixCodec(0x5A)));
    let header = u32::from_le_bytes(bytes[..4].try_into().unwrap());
    assert_ne!(header & COMPRESSED_CHUNK_FLAG, 0);
    assert_eq!(
        decode_row_vector_chunk(&bytes).unwrap_err().code,
        goose_ir::ErrorCode::DataCorruption
    );
    let decoded =
        decode_row_vector_chunk_with_codecs(&bytes, None, Some(&PrefixCodec(0x5A))).unwrap();
    assert_eq!(decoded, vec![batch]);
}

#[test]
fn wire_caps_decoded_length_before_consulting_the_codec() {
    let mut frame = (COMPRESSED_CHUNK_FLAG | 1).to_le_bytes().to_vec();
    frame.extend_from_slice(&((512u32 * 1024 * 1024) + 1).to_le_bytes());
    frame.push(0);
    let error = decode_row_vector_chunk(&frame).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
}

#[test]
fn encoded_morsels_share_schema_and_preserve_values_and_encodings() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("c", DataType::Int64, true),
        Field::new("d", DataType::Utf8, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let words = [
        ScalarValue::Utf8("短".into()),
        ScalarValue::Utf8("long text with 🦀".into()),
        ScalarValue::Null(DataType::Utf8),
    ];
    let values = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &words)
            .unwrap()
            .to_flat(),
    );
    let batch = RowVector::new(
        schema,
        vec![
            Vector::new_constant(ScalarValue::Int64(17), 3),
            Vector::Dictionary(DictionaryVector {
                indices: vec![0, 1, 2].into(),
                values: values.clone(),
                nulls: Some(Bitmap::from_bools(&[true, false, true])),
            }),
            values.to_vector(),
        ],
    )
    .unwrap();
    let selective = batch.take(&[1]);
    let wire = encode_row_vector_chunk(&[batch.clone(), selective.clone()]);
    let decoded = decode_row_vector_chunk(&wire).unwrap();
    assert!(Arc::ptr_eq(&decoded[0].schema, &decoded[1].schema));
    assert!(matches!(decoded[0].columns[0], Vector::Constant(_)));
    assert!(matches!(decoded[0].columns[1], Vector::Dictionary(_)));
    assert!(matches!(decoded[1].columns[1], Vector::Flat(_)));
    for (a, b) in decoded.iter().zip([batch, selective]) {
        for row in 0..b.num_rows {
            assert_eq!(a.get_row(row), b.get_row(row));
        }
    }
    for len in 0..wire.len() {
        assert!(decode_row_vector_chunk(&wire[..len]).is_err());
    }
    assert!(
        decode_row_vector_chunk(&encode_row_vector_chunk(&[]))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn utf8_boundary_and_dictionary_domain_are_checked() {
    // 1. Corrupt a GooseFrame UTF-8 slice length so it splits a multi-byte character ("é").
    let s_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let s_batch = RowVector::new(
        s_schema,
        vec![Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("é".into())]).unwrap()],
    )
    .unwrap();
    let mut s_frame = GooseFrame::encode_batch(&s_batch);
    // Locate the [offset=0u32, len=2u32] slice entry at body_start and corrupt len from 2 -> 1.
    let meta_len = u32::from_le_bytes(s_frame[16..20].try_into().unwrap()) as usize;
    let body_start = 64 + ((meta_len + 63) & !63);
    assert_eq!(
        &s_frame[body_start..body_start + 8],
        &[0, 0, 0, 0, 2, 0, 0, 0]
    );
    s_frame[body_start + 4] = 1;
    let s_err =
        GooseFrame::mount_slab(MutableAlignedSlab::from_slice(&s_frame).freeze()).unwrap_err();
    assert_eq!(s_err.code, goose_ir::ErrorCode::DataCorruption);

    // 2. Corrupt a dictionary index in a chunk wire payload so it points outside value domain.
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let batch = RowVector::new(
        schema,
        vec![Vector::Dictionary(DictionaryVector {
            indices: vec![0, 0].into(),
            values: Arc::new(Vector::new_constant(ScalarValue::Int32(3), 1).to_flat()),
            nulls: None,
        })],
    )
    .unwrap();
    let mut wire = encode_row_vector_chunk(&[batch]);
    // Chunk layout: [count:4][frame_len:4][GooseFrame...].
    // Inside GooseFrame body: values (4B, padded to 64B), then indices ([0u32, 0u32] = 8B at
    // end).
    let idx_offset = wire.len() - 8;
    wire[idx_offset] = 1;
    let err = decode_row_vector_chunk(&wire).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
    assert!(err.message.contains("Dictionary key"));
}
