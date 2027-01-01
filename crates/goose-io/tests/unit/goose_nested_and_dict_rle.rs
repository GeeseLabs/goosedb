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

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::BooleanArray;
use arrow_array::Float64Array;
use arrow_array::Int64Array;
use arrow_array::LargeListArray;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::StructArray;
use arrow_buffer::BooleanBuffer;
use arrow_buffer::NullBuffer;
use arrow_buffer::OffsetBuffer;
use arrow_buffer::ScalarBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields as ArrowFields;
use arrow_schema::Schema as ArrowSchema;
use goose_format::file::FILE_INCOMPAT_NESTED_TYPES;
use goose_format::paged::DICT_ENTRIES_FSST;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageIndex;
use goose_io::credentials::StorageCredentials;
use goose_io::goose_db::GooseFile;
use goose_io::goose_db::GooseFileWriter;
use goose_io::goose_db::GooseWriteOptions;
use goose_io::goose_db::nested::NestedGooseReader;
use goose_io::goose_db::nested::NestedGooseWriter;
use goose_io::goose_db::nested::NestedProjection;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::expr::binary;
use goose_ir::expr::col_ref;
use goose_ir::expr::lit;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::TableSource;
use goose_vector::Vector;

fn scan_all(source: &dyn TableSource, preds: &[Expr]) -> Vec<RowVector> {
    let req = ScanPlanRequest::new(None, preds, 4_096);
    let (morsels, _) = source.plan_morsels(req).unwrap();
    let mut out = Vec::new();
    for m in &morsels {
        out.extend(source.read_morsel(m, 4_096).unwrap());
    }
    out
}

#[test]
fn goose_file_dict_rle_and_fsst_dict_end_to_end_scan_filter_and_fetch_rows() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("uri", DataType::Utf8, false),
    ]);
    let n = 4_096usize;
    let ids: Vec<i64> = (0..n as i64).collect();
    // 16 clustered runs of 256 rows with nulls -> triggers PageEncoding::DictRle.
    let regions: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 97 == 0 {
                None
            } else {
                Some(format!("region-{:02}", i / 256))
            }
        })
        .collect();
    // 64 long repetitive URLs -> triggers DICT_ENTRIES_FSST.
    let uris: Vec<String> = (0..n)
        .map(|i| {
            let bucket = i % 64;
            format!(
                "https://cdn.geeselabs.example.com/datasets/telemetry/2027/01/bucket={bucket:03}/segment-00001.goose"
            )
        })
        .collect();

    let id_vec = Vector::Flat(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from_slice(&ids),
        nulls: None,
    });
    let mut region_b = goose_vector::StringViewBuilder::with_capacity(n);
    for r in &regions {
        match r {
            Some(s) => region_b.append_str(s),
            None => region_b.append_null(),
        }
    }
    let mut uri_b = goose_vector::StringViewBuilder::with_capacity(n);
    for u in &uris {
        uri_b.append_str(u);
    }
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            id_vec,
            Vector::Flat(region_b.finish()),
            Vector::Flat(uri_b.finish()),
        ],
    )
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dict_rle_fsst.goose");
    let mut writer = GooseFileWriter::create(&path, &schema, GooseWriteOptions::default()).unwrap();
    writer.write_batch(&batch).unwrap();
    writer.finish().unwrap();
    let raw_bytes = std::fs::read(&path).unwrap();

    // Verify on-disk encodings: col 1 uses DictRle and col 2 uses DICT_ENTRIES_FSST.
    let gf =
        GooseFile::open_location(path.to_str().unwrap(), StorageCredentials::default()).unwrap();
    assert_eq!(gf.view().trailer.incompat_features, 0);
    let sv = gf.view().stripe(0).unwrap();
    let col1 = sv.column(1).unwrap().paged_meta().unwrap();
    let pgi1_bytes = &raw_bytes[col1.page_index.offset as usize
        ..col1.page_index.offset as usize + col1.page_index.compressed_len as usize];
    let pgi1 = PageIndex::decode(pgi1_bytes, col1.page_count, col1.data_len).unwrap();
    assert_eq!(pgi1.pages[0].encoding(), PageEncoding::DictRle);

    let col2 = sv.column(2).unwrap().paged_meta().unwrap();
    let dict2_span = col2.dict.expect("col2 dictionary sidecar");
    let dict2_hdr = u32::from_le_bytes(
        raw_bytes[dict2_span.offset as usize..dict2_span.offset as usize + 4]
            .try_into()
            .unwrap(),
    );
    assert_ne!(dict2_hdr & DICT_ENTRIES_FSST, 0);
    assert!(col2.fsst.is_some());

    // Full scan matches input verbatim.
    let src = gf.open_table("dict_rle_fsst");
    let scanned = scan_all(&src, &[]);
    assert_eq!(scanned.len(), 1);
    assert_eq!(scanned[0], batch);

    // Filtered scan on DictRle column (`region = 'region-03'`).
    let pred = [binary(
        col_ref(schema.field(1)),
        BinaryOp::Eq,
        lit(ScalarValue::Utf8("region-03".to_owned())),
    )];
    let filtered = scan_all(&src, &pred);
    let total_matched: usize = filtered.iter().map(|b| b.num_rows).sum();
    let expected_matched = regions
        .iter()
        .filter(|r| r.as_deref() == Some("region-03"))
        .count();
    assert_eq!(total_matched, expected_matched);

    // Sub-page random row fetch across both DictRle and DICT_ENTRIES_FSST columns.
    let row_ids = [0u64, 97, 256, 777, 2048, 4095];
    let fetched = gf.fetch_rows(&row_ids, &[0, 1, 2]).unwrap();
    assert_eq!(fetched.num_rows, row_ids.len());
    for (slot, &rid) in row_ids.iter().enumerate() {
        let r = rid as usize;
        assert_eq!(
            fetched.columns[0].get_scalar(slot),
            ScalarValue::Int64(r as i64)
        );
        let expected_region = match &regions[r] {
            Some(s) => ScalarValue::Utf8(s.clone()),
            None => ScalarValue::Null(DataType::Utf8),
        };
        assert_eq!(fetched.columns[1].get_scalar(slot), expected_region);
        assert_eq!(
            fetched.columns[2].get_scalar(slot),
            ScalarValue::Utf8(uris[r].clone())
        );
    }
}

#[test]
fn nested_arrow_struct_list_map_round_trip_and_subfield_pruning() {
    let inner_fields = ArrowFields::from(vec![
        Arc::new(ArrowField::new("x", ArrowDataType::Float64, false)),
        Arc::new(ArrowField::new("y", ArrowDataType::Boolean, true)),
    ]);
    let user_fields = ArrowFields::from(vec![
        Arc::new(ArrowField::new("name", ArrowDataType::Utf8, true)),
        Arc::new(ArrowField::new("bio", ArrowDataType::Utf8, true)),
        Arc::new(ArrowField::new("score", ArrowDataType::Int64, false)),
        Arc::new(ArrowField::new(
            "inner",
            ArrowDataType::Struct(inner_fields.clone()),
            true,
        )),
    ]);
    let list_item = Arc::new(ArrowField::new("item", ArrowDataType::Int64, true));
    let large_list_item = Arc::new(ArrowField::new("tag", ArrowDataType::Utf8, true));
    let map_kv = ArrowFields::from(vec![
        Arc::new(ArrowField::new("key", ArrowDataType::Utf8, false)),
        Arc::new(ArrowField::new("value", ArrowDataType::Int64, true)),
    ]);
    let map_entries = Arc::new(ArrowField::new(
        "entries",
        ArrowDataType::Struct(map_kv.clone()),
        false,
    ));
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Arc::new(ArrowField::new("id", ArrowDataType::Int64, false)),
        Arc::new(ArrowField::new(
            "user",
            ArrowDataType::Struct(user_fields.clone()),
            true,
        )),
        Arc::new(ArrowField::new(
            "nums",
            ArrowDataType::List(Arc::clone(&list_item)),
            true,
        )),
        Arc::new(ArrowField::new(
            "tags",
            ArrowDataType::LargeList(Arc::clone(&large_list_item)),
            true,
        )),
        Arc::new(ArrowField::new(
            "attrs",
            ArrowDataType::Map(Arc::clone(&map_entries), false),
            true,
        )),
    ]));

    let id_arr: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30, 40]));
    let inner_arr: ArrayRef = Arc::new(
        StructArray::try_new(
            inner_fields,
            vec![
                Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5, 4.5])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(false),
                    Some(true),
                ])),
            ],
            Some(NullBuffer::new(BooleanBuffer::from(vec![
                true, true, false, true,
            ]))),
        )
        .unwrap(),
    );
    let user_arr: ArrayRef = Arc::new(
        StructArray::try_new(
            user_fields,
            vec![
                Arc::new(StringArray::from(vec![
                    Some("alice"),
                    None,
                    Some("carol"),
                    Some("dave"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("long bio text alpha"),
                    Some("long bio text beta"),
                    Some("long bio text gamma"),
                    Some("long bio text delta"),
                ])),
                Arc::new(Int64Array::from(vec![100, 200, 300, 400])),
                inner_arr,
            ],
            Some(NullBuffer::new(BooleanBuffer::from(vec![
                true, false, true, true,
            ]))),
        )
        .unwrap(),
    );
    let nums_arr: ArrayRef = Arc::new(
        ListArray::try_new(
            list_item,
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 2, 2, 5])),
            Arc::new(Int64Array::from(vec![
                Some(1),
                None,
                Some(7),
                Some(8),
                Some(9),
            ])),
            Some(NullBuffer::new(BooleanBuffer::from(vec![
                true, false, true, true,
            ]))),
        )
        .unwrap(),
    );
    let tags_arr: ArrayRef = Arc::new(
        LargeListArray::try_new(
            large_list_item,
            OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 1, 3, 3, 4])),
            Arc::new(StringArray::from(vec![
                Some("a"),
                Some("b"),
                None,
                Some("c"),
            ])),
            None,
        )
        .unwrap(),
    );
    let map_entries_arr = StructArray::try_new(
        map_kv,
        vec![
            Arc::new(StringArray::from(vec!["k1", "k2", "k3"])),
            Arc::new(Int64Array::from(vec![Some(11), None, Some(33)])),
        ],
        None,
    )
    .unwrap();
    let attrs_arr: ArrayRef = Arc::new(
        MapArray::try_new(
            map_entries,
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 2, 2, 3])),
            map_entries_arr,
            Some(NullBuffer::new(BooleanBuffer::from(vec![
                true, false, true, true,
            ]))),
            false,
        )
        .unwrap(),
    );

    let batch = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![id_arr, user_arr, nums_arr, tags_arr, attrs_arr],
    )
    .unwrap();

    let mut writer =
        NestedGooseWriter::new(Vec::new(), &arrow_schema, GooseWriteOptions::default()).unwrap();
    writer.write_batch(&batch).unwrap();
    let (file_bytes, _receipt) = writer.finish().unwrap();

    let reader = NestedGooseReader::open_bytes(file_bytes).unwrap();
    assert_eq!(
        reader.view().trailer.incompat_features,
        FILE_INCOMPAT_NESTED_TYPES
    );
    let (full_out, _stats) = reader.read_stripe(0, None, None).unwrap();
    assert_eq!(full_out, batch);

    // Sub-field projection pruning: read ONLY `id` and `user.name` -> 0 bytes / 0 pages on
    // `user.bio`, `user.score`, `user.inner.*`, `nums.*`, `tags.*`, `attrs.*`.
    let proj =
        NestedProjection::from_paths(&reader.view().schema, reader.tree(), &["id", "user.name"])
            .unwrap();
    let (proj_out, stats) = reader.read_stripe(0, Some(&proj), None).unwrap();
    assert_eq!(proj_out.num_rows(), 4);
    assert_eq!(proj_out.num_columns(), 2);
    let user_out = proj_out
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(user_out.num_columns(), 1);
    assert_eq!(
        user_out.column(0).as_ref(),
        batch
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column(0)
            .as_ref()
    );
    assert_eq!(user_out.nulls(), batch.column(1).nulls());

    // Assert zero I/O for every excluded physical column.
    for col_idx in 0..reader.view().schema.fields.len() {
        if !proj.is_included(col_idx) {
            assert_eq!(
                stats.pages_read_per_col[col_idx],
                0,
                "excluded column {col_idx} ({}) must read 0 pages",
                reader.view().schema.fields[col_idx].name
            );
            assert_eq!(
                stats.bytes_read_per_col[col_idx],
                0,
                "excluded column {col_idx} ({}) must read 0 bytes",
                reader.view().schema.fields[col_idx].name
            );
        }
    }
}

#[test]
fn nested_list_parent_to_child_page_pruning_via_gof1_child_spans() {
    // 3 root pages of 4,096 rows each (12,288 root rows):
    // - Page 0: 2 elements per row -> 8,192 child rows (child pages 0..2)
    // - Page 1: 0 elements per row (all empty/null) -> 0 child rows (zero child I/O!)
    // - Page 2: 3 elements per row -> 12,288 child rows (child pages 2..5)
    let page_rows = 4_096usize;
    let total_rows = 3 * page_rows;
    let item_field = Arc::new(ArrowField::new("item", ArrowDataType::Int64, false));
    let schema = Arc::new(ArrowSchema::new(vec![
        Arc::new(ArrowField::new("id", ArrowDataType::Int64, false)),
        Arc::new(ArrowField::new(
            "vals",
            ArrowDataType::List(Arc::clone(&item_field)),
            true,
        )),
    ]));

    let ids: ArrayRef = Arc::new(Int64Array::from((0..total_rows as i64).collect::<Vec<_>>()));
    let mut offsets = Vec::with_capacity(total_rows + 1);
    let mut child_vals = Vec::with_capacity(20_480);
    let mut valids = Vec::with_capacity(total_rows);
    let mut acc = 0i32;
    offsets.push(0i32);
    for r in 0..total_rows {
        let p = r / page_rows;
        match p {
            0 => {
                valids.push(true);
                child_vals.push((r * 2) as i64);
                child_vals.push((r * 2 + 1) as i64);
                acc += 2;
            }
            1 => {
                valids.push(r % 2 == 0);
            }
            _ => {
                valids.push(true);
                child_vals.push((r * 3) as i64);
                child_vals.push((r * 3 + 1) as i64);
                child_vals.push((r * 3 + 2) as i64);
                acc += 3;
            }
        }
        offsets.push(acc);
    }
    let list_arr: ArrayRef = Arc::new(
        ListArray::try_new(
            item_field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Arc::new(Int64Array::from(child_vals)),
            Some(NullBuffer::new(BooleanBuffer::from(valids))),
        )
        .unwrap(),
    );
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![ids, list_arr]).unwrap();

    let mut writer =
        NestedGooseWriter::new(Vec::new(), &schema, GooseWriteOptions::default()).unwrap();
    writer.write_batch(&batch).unwrap();
    let (file_bytes, _) = writer.finish().unwrap();

    let reader = NestedGooseReader::open_bytes(file_bytes).unwrap();
    let child_col = 2usize;

    // Prune to parent page 1 (all empty/null lists) -> ZERO child pages read!
    let (p1_batch, p1_stats) = reader.read_stripe(0, None, Some(&[1])).unwrap();
    assert_eq!(p1_batch, batch.slice(page_rows, page_rows));
    assert_eq!(p1_stats.pages_read_per_col[child_col], 0);
    assert_eq!(p1_stats.bytes_read_per_col[child_col], 0);

    // Prune to parent page 2 -> reads ONLY child pages 2..5 (3 pages out of 5 total).
    let (p2_batch, p2_stats) = reader.read_stripe(0, None, Some(&[2])).unwrap();
    assert_eq!(p2_batch, batch.slice(2 * page_rows, page_rows));
    assert_eq!(p2_stats.pages_read_per_col[child_col], 3);
}

#[test]
fn nested_all_empty_list_stripe_round_trip() {
    let item_field = Arc::new(ArrowField::new("item", ArrowDataType::Utf8, true));
    let schema = Arc::new(ArrowSchema::new(vec![Arc::new(ArrowField::new(
        "empty_tags",
        ArrowDataType::List(Arc::clone(&item_field)),
        true,
    ))]));
    let list_arr: ArrayRef = Arc::new(
        ListArray::try_new(
            item_field,
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 0, 0, 0, 0])),
            Arc::new(StringArray::from(Vec::<Option<&str>>::new())),
            Some(NullBuffer::new(BooleanBuffer::from(vec![
                true, false, true, false,
            ]))),
        )
        .unwrap(),
    );
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![list_arr]).unwrap();

    let mut writer =
        NestedGooseWriter::new(Vec::new(), &schema, GooseWriteOptions::default()).unwrap();
    writer.write_batch(&batch).unwrap();
    let (file_bytes, _) = writer.finish().unwrap();

    let reader = NestedGooseReader::open_bytes(file_bytes).unwrap();
    let (got, stats) = reader.read_stripe(0, None, None).unwrap();
    assert_eq!(got, batch);
    assert_eq!(stats.pages_read_per_col[1], 0);
}
