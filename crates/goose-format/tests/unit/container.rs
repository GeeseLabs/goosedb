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

//! Standalone zero-engine-dependency `.goose` 1.0 container write & read round-trip tests.

mod tests {
    use std::collections::BTreeMap;
    use std::io::Cursor;

    use bytes::Bytes;
    use goose_format::WriteOptions;
    use goose_format::file::FILE_VERSION;
    use goose_format::file::GooseContainerWriter;
    use goose_format::file::GooseFileView;
    use goose_format::paged::PageCodec;
    use goose_format::paged::PageEncoding;
    use goose_format::paged::PageIndex;
    use goose_format::paged::PageMinMax;
    use goose_format::paged::PagePayload;
    use goose_format::paged::PageSink;
    use goose_format::paged::encode_i64_for_body;
    use goose_format::paged::encode_null_header_with;
    use goose_format::schema::FormatScalar;
    use goose_format::schema::GooseField;
    use goose_format::schema::GooseLogicalType;
    use goose_format::schema::GooseSchema;
    use goose_format::schema::PhysicalType;
    use goose_format::stripe::ColumnChunkMeta;
    use goose_format::stripe::DistinctCount;
    use goose_format::stripe::StripeMeta;

    #[test]
    fn standalone_container_write_and_read_roundtrip() {
        let schema = GooseSchema {
            fields: vec![GooseField {
                id: 1,
                name: "id".to_owned(),
                physical_type: PhysicalType::Int64,
                logical_type: GooseLogicalType::None,
                nullable: false,
                metadata: BTreeMap::new(),
            }],
            metadata: BTreeMap::new(),
        };
        let options = WriteOptions::default();
        options.validate(&schema).unwrap();

        let vals = [10i64, 20, 30, 40, 50];
        let mut writer = GooseContainerWriter::new(
            Cursor::new(Vec::new()),
            schema.clone(),
            options,
            Vec::new(),
            BTreeMap::new(),
        )
        .unwrap();

        let (col_meta, pgi_bytes) = {
            let (out, _) = writer.parts_mut();
            let mut sink = PageSink::new(out, vals.len(), 4_096, 3).unwrap();
            let mut raw = Vec::new();
            let nulls = encode_null_header_with(vals.len(), false, |_| true, &mut raw);
            encode_i64_for_body(&vals, |_| true, &mut raw);
            sink.push(
                out,
                PagePayload {
                    raw: &raw,
                    encoding: PageEncoding::ForBitPack,
                    num_rows: vals.len(),
                    null_count: nulls,
                    min_max: PageMinMax::I64(10, 50),
                    length_range: None,
                },
                PageCodec::None,
            )
            .unwrap();
            let summary = sink.finish().unwrap();
            let col = ColumnChunkMeta {
                uncompressed_len: summary.uncompressed_len,
                logical_bytes: schema.fields[0].fixed_bytes(vals.len()) as u64,
                null_count: 0,
                distinct_count: Some(DistinctCount::Exact(vals.len() as u64)),
                min: Some(FormatScalar::Int64(10)),
                max: Some(FormatScalar::Int64(50)),
                paged: summary.meta(PhysicalType::Int64),
                bloom: None,
                page_dict_mask: None,
                length_range: None,
                metadata: BTreeMap::new(),
            };
            (col, Bytes::from(summary.page_index_bytes))
        };

        writer
            .push_stripe(
                StripeMeta {
                    stripe_id: 0,
                    num_rows: vals.len() as u64,
                    columns: vec![col_meta],
                },
                &[None],
                vec![pgi_bytes],
            )
            .unwrap();
        let (cursor, receipt) = writer.finish().unwrap();
        assert_eq!(receipt.rows, vals.len() as u64);

        let image = cursor.into_inner();
        let view = GooseFileView::open_bytes(&image).unwrap();
        assert_eq!(view.trailer.version, FILE_VERSION);
        assert_eq!(view.total_rows, vals.len() as u64);
        assert_eq!(view.schema, schema);
        view.validate_all_stripes().unwrap();

        let sv = view.stripe(0).unwrap();
        let cv = sv.column(0).unwrap();
        let stats = cv.chunk_stats(&view.schema.fields[0]).unwrap();
        assert_eq!(stats.min, Some(FormatScalar::Int64(10)));
        assert_eq!(stats.max, Some(FormatScalar::Int64(50)));

        let paged = cv.paged_meta().unwrap();
        let cached = view
            .cached_page_index_bytes(&paged.page_index)
            .unwrap()
            .expect("small file PGI1 should hit tail buffer");
        let idx = PageIndex::decode(&cached, paged.page_count, paged.data_len).unwrap();
        assert_eq!(idx.pages.len(), 1);
        assert_eq!(idx.pages[0].min_max, PageMinMax::I64(10, 50));
    }
}
