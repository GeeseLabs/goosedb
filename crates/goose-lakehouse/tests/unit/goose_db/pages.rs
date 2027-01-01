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

use super::*;

#[test]
fn v2_page_level_zone_map_pruning_skips_pages_and_saves_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pruning.goose");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);
    let n = 65_536usize; // 16 pages of 4,096 rows inside a single stripe.
    let ks: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let payloads: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("payload-row-{i:08}-{}", "x".repeat(48))))
        .collect();
    let data = batch(&schema, &[ks, payloads]);
    write_single(&path, &schema, std::slice::from_ref(&data));

    let db = inspect(&path);
    assert_eq!(db.format_version(), FILE_VERSION);
    assert!(db.page_index_bytes() > 0);

    // Full scan baseline.
    let src_full = db.open_table("t");
    let (m_full, _) = src_full
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .unwrap();
    assert_eq!(m_full.len(), 1);
    let full_rows: usize = m_full
        .iter()
        .flat_map(|m| src_full.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(full_rows, n);
    let full_metrics = src_full.scan_metrics();
    assert_eq!(full_metrics.total_pages, 16);
    assert_eq!(full_metrics.pruned_pages, 0);

    // Selective filter touching only page 0 (k < 1000): skips 15/16 pages!
    let src_sel = db.open_table("t");
    let filter = goose_ir::col("k").lt(Expr::Literal(ScalarValue::Int64(1000)));
    let (m_sel, _) = src_sel
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            std::slice::from_ref(&filter),
            4096,
        ))
        .unwrap();
    let sel_rows: usize = m_sel
        .iter()
        .flat_map(|m| src_sel.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(sel_rows, 1000);
    let sel_metrics = src_sel.scan_metrics();
    assert_eq!(sel_metrics.total_pages, 16);
    assert_eq!(sel_metrics.pruned_pages, 15);
    assert!(
        sel_metrics.bytes_read * 4 < full_metrics.bytes_read,
        "expected >4x I/O reduction from page pruning: sel={} vs full={}",
        sel_metrics.bytes_read,
        full_metrics.bytes_read
    );
}

#[test]
fn v2_fsst_encoded_domain_eq_and_prefix_like_pushdown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fsst.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("url", DataType::Utf8, false),
    ]);
    let n = 20_480usize; // 5 pages -> eligible for FSST.
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    let mut next_u64 = || -> u64 {
        rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    let urls: Vec<ScalarValue> = (0..n)
        .map(|i| {
            let prefix = match i % 5 {
                0 => "aa00",
                1 => "bb11",
                2 => "cc22",
                3 => "dd33",
                _ => "ee44",
            };
            let hi = next_u64();
            let lo = next_u64();
            ScalarValue::Utf8(format!("{prefix}{hi:016x}{lo:012x}"))
        })
        .collect();
    let data = batch(&schema, &[ids, urls.clone()]);
    write_single(&path, &schema, std::slice::from_ref(&data));

    let db = inspect(&path);
    let url_col = db.view().stripe(0).unwrap().column(1).unwrap();
    assert!(
        url_col.paged_meta().unwrap().fsst.is_some(),
        "expected FSST table on URL column"
    );

    // 1. Exact Eq pushdown (encoded-domain compare, zero string decode for non-matches).
    let target_str = match &urls[12_345] {
        ScalarValue::Utf8(s) => s.clone(),
        _ => unreachable!(),
    };
    let src_eq = db.open_table("web");
    let eq_filter = goose_ir::col("url").eq(Expr::Literal(ScalarValue::Utf8(target_str.clone())));
    let (m_eq, _) = src_eq
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            std::slice::from_ref(&eq_filter),
            4096,
        ))
        .unwrap();
    let eq_batches: Vec<RowVector> = m_eq
        .iter()
        .flat_map(|m| src_eq.read_morsel(m, 4096).unwrap())
        .map(|b| b.compact())
        .filter(|b| b.num_rows > 0)
        .collect();
    assert_eq!(eq_batches.len(), 1);
    assert_eq!(eq_batches[0].num_rows, 1);
    assert_eq!(eq_batches[0].get_row(0)[0], ScalarValue::Int64(12_345));

    // 2. Prefix LIKE pushdown (prefix-only FSST decode).
    let src_pfx = db.open_table("web");
    let pfx_filter = Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Like,
        args: vec![
            Expr::Column {
                id: Default::default(),
                qualifier: None,
                name: "url".into(),
                data_type: DataType::Utf8,
            },
            Expr::Literal(ScalarValue::Utf8("dd33%".into())),
        ],
        data_type: DataType::Boolean,
    };
    let (m_pfx, _) = src_pfx
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            std::slice::from_ref(&pfx_filter),
            4096,
        ))
        .unwrap();
    let pfx_count: usize = m_pfx
        .iter()
        .flat_map(|m| src_pfx.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(pfx_count, n / 5);
}

#[test]
fn v2_dict_bitpack_predicate_and_page_crc_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dict_crc.goose");
    let schema = Schema::new(vec![
        Field::new("flag", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 8_192usize;
    let flags: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(["AIR", "RAIL", "SHIP", "TRUCK"][i % 4].into()))
        .collect();
    let vs: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let data = batch(&schema, &[flags, vs]);
    write_single(&path, &schema, std::slice::from_ref(&data));

    let db = inspect(&path);
    let flag_paged = db
        .view()
        .stripe(0)
        .unwrap()
        .column(0)
        .unwrap()
        .paged_meta()
        .unwrap();
    assert!(flag_paged.dict.is_some());

    let src = db.open_table("d");
    let filter = goose_ir::col("flag").eq(Expr::Literal(ScalarValue::Utf8("RAIL".into())));
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            std::slice::from_ref(&filter),
            4096,
        ))
        .unwrap();
    let rows: usize = morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(rows, n / 4);

    // Flip 1 bit inside the first paged payload and confirm CRC32 detects corruption.
    let mut raw = std::fs::read(&path).unwrap();
    let page_off = flag_paged.data_offset as usize;
    raw[page_off] ^= 0x40;
    std::fs::write(&path, raw).unwrap();
    let corrupted = inspect(&path).open_table("d");
    let (morsels, _) = corrupted
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .unwrap();
    let err = corrupted.read_morsel(&morsels[0], 4096).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(err.message.contains("checksum"));
}

#[test]
fn v2_full_range_uint64_round_trips_through_plain_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("u64.goose");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("u", DataType::UInt64, true),
    ]);
    let n = 10_000usize;
    let value = |i: usize| match i % 7 {
        0 => ScalarValue::Null(DataType::UInt64),
        1 => ScalarValue::UInt64(u64::MAX - i as u64),
        _ => ScalarValue::UInt64(i as u64),
    };
    let ks: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let us: Vec<ScalarValue> = (0..n).map(value).collect();
    let data = batch(&schema, &[ks, us]);
    write_single(&path, &schema, std::slice::from_ref(&data));
    let src = inspect(&path).open_table("t");
    let collect = |filters: &[Expr]| {
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, filters, 4096))
            .unwrap();
        let mut rows = Vec::new();
        for m in &morsels {
            for b in src.read_morsel(m, 4096).unwrap() {
                let b = b.compact();
                rows.extend(
                    (0..b.num_rows).map(|r| (b.column(0).get_scalar(r), b.column(1).get_scalar(r))),
                );
            }
        }
        rows
    };
    let all = collect(&[]);
    assert_eq!(all.len(), n);
    for (i, (k, u)) in all.iter().enumerate() {
        assert_eq!((k, u), (&ScalarValue::Int64(i as i64), &value(i)));
    }
    // A sparse filter on another column decodes the UInt64 pages selectively.
    let filter = goose_ir::col("k")
        .eq(Expr::Literal(ScalarValue::Int64(4_096 + 8)))
        .or(goose_ir::col("k").eq(Expr::Literal(ScalarValue::Int64(4_096 + 14))));
    assert_eq!(
        collect(std::slice::from_ref(&filter)),
        [4_096 + 8, 4_096 + 14].map(|i| (ScalarValue::Int64(i as i64), value(i)))
    );
}

#[test]
fn shared_v2_col_metas_reject_malformed_coalesce_windows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("coalesce.goose");
    let schema = Schema::new(vec![
        Field::new("flag", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 8_192usize;
    let flags: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(["AIR", "RAIL", "SHIP", "TRUCK"][i % 4].into()))
        .collect();
    let vs: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let data = batch(&schema, &[flags, vs]);
    write_single(&path, &schema, std::slice::from_ref(&data));

    let db = inspect(&path);
    let stripe = db.view().stripe(0).unwrap();
    let columns: Vec<ColumnChunkMeta> = (0..schema.len())
        .map(|i| stripe.column(i).unwrap().to_owned_meta().unwrap())
        .collect();
    let good = columns[0].paged.clone();
    assert!(good.dict.is_some());
    assert_eq!(
        check_coalesce_whole_col(&good),
        usize::try_from(good.storage_bytes() - u64::from(good.page_index.compressed_len)).ok()
    );
    let src = db.open_table("d");
    let load = |columns: &[ColumnChunkMeta]| {
        let shared = SharedStripeMeta {
            cols: parking_lot::Mutex::new(vec![None; columns.len()]),
            remaining_morsels: std::sync::atomic::AtomicUsize::new(1),
        };
        src.load_shared_v2_col_metas(&shared, &[0], columns, &schema, true, None)
    };
    let loaded = load(&columns).unwrap();
    assert!(loaded[0].1.prefetched_data.is_some());
    assert!(loaded[0].1.dict.is_some());

    let with = |edit: &dyn Fn(&mut PagedColumnMeta)| {
        let mut columns = columns.clone();
        let p = &mut columns[0].paged;
        edit(p);
        let window = check_coalesce_whole_col(p);
        (columns, window)
    };
    // A dictionary that overlaps the data pages keeps the window length unchanged, but the
    // spans no longer tile it, so it must not be sliced out of the coalesced data.
    let (overlap, window) = with(&|p| p.dict.as_mut().unwrap().offset = p.data_offset);
    assert_eq!(window, None);
    assert_eq!(
        load(&overlap).err().unwrap().code,
        ErrorCode::DataCorruption
    );
    // A gap before the dictionary leaves bytes in the window that no span describes.
    let (gap, window) = with(&|p| p.dict.as_mut().unwrap().offset += 1);
    assert_eq!(window, None);
    assert_eq!(load(&gap).err().unwrap().code, ErrorCode::DataCorruption);
    // Data that runs into the next span is read span by span instead of coalesced.
    let (long_data, window) = with(&|p| p.data_len += 1);
    assert_eq!(window, None);
    match load(&long_data) {
        Ok(metas) => assert!(metas[0].1.prefetched_data.is_none()),
        Err(error) => assert_eq!(error.code, ErrorCode::DataCorruption),
    }
    // Spans before the data or past the end of the address space never form a window.
    assert_eq!(with(&|p| p.data_offset -= 1).1, None);
    assert_eq!(
        with(&|p| p.dict.as_mut().unwrap().offset = u64::MAX - 1).1,
        None
    );
    assert_eq!(with(&|p| p.data_len = u64::MAX).1, None);
    // Slicing a window that is shorter than its spans is rejected, not a panic.
    for len in [0, 3, check_coalesce_whole_col(&good).unwrap() - 1] {
        let short = Bytes::from(vec![0u8; len]);
        assert_eq!(
            slice_coalesced_paged_col(&good, &short).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }
}

#[test]
fn pgi1_forward_compat_skips_unknown_stats_and_extra_fixed_bytes() {
    use goose_lakehouse::goose_format::paged::PageCodec;
    use goose_lakehouse::goose_format::paged::PageEncoding;
    use goose_lakehouse::goose_format::paged::PageEntry;
    use goose_lakehouse::goose_format::paged::PageLayout;
    use goose_lakehouse::goose_format::paged::PageMinMax;
    use goose_lakehouse::goose_format::test_utils::PAGE_INDEX_MAGIC;
    use goose_lakehouse::goose_format::test_utils::PAGE_INDEX_VERSION;

    // Craft a future PGI1 index with:
    // - fixed_entry_bytes = 30 (4 extra trailing bytes per entry)
    // - compat_flags = 0x0007 (non-zero compat flags -> ignored)
    // - 2 TLV stat records: unknown stat_kind = 99, plus stat_kind = 1 with unknown min_max tag =
    //   77
    let mut buf = Vec::new();
    buf.extend_from_slice(PAGE_INDEX_MAGIC);
    buf.extend_from_slice(&PAGE_INDEX_VERSION.to_le_bytes());
    buf.extend_from_slice(&30u16.to_le_bytes()); // fixed_entry_bytes = 26 + 4
    buf.extend_from_slice(&0u16.to_le_bytes()); // incompat_flags = 0
    buf.extend_from_slice(&7u16.to_le_bytes()); // compat_flags = 7 (ignored)
    buf.extend_from_slice(&1u32.to_le_bytes()); // page_count = 1

    // Entry fixed 26 bytes + 4 extra bytes:
    buf.extend_from_slice(&0u32.to_le_bytes()); // rel_offset
    buf.extend_from_slice(&16u32.to_le_bytes()); // compressed_len
    buf.extend_from_slice(&16u32.to_le_bytes()); // uncompressed_len
    buf.extend_from_slice(&0x1234u32.to_le_bytes()); // crc32
    buf.extend_from_slice(&100u32.to_le_bytes()); // num_rows
    buf.extend_from_slice(&0u32.to_le_bytes()); // null_count
    buf.push(PageEncoding::Plain as u8);
    buf.push(PageCodec::None as u8);
    buf.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]); // future extra fixed field

    // Variable stats block: TLV1 (kind=99, len=5) + TLV2 (kind=1, len=4, unknown tag=77)
    let stats_payload: Vec<u8> = vec![
        99, 5, 0, 1, 2, 3, 4, 5, // unknown stat_kind 99
        1, 4, 0, 77, 0xAA, 0xBB, 0xCC, // minmax with unknown tag 77 -> degrades to None
    ];
    buf.extend_from_slice(&(stats_payload.len() as u16).to_le_bytes());
    buf.extend_from_slice(&stats_payload);

    let decoded = PageIndex::decode(&buf, 1, 16).unwrap();
    assert_eq!(decoded.pages.len(), 1);
    assert_eq!(decoded.pages[0].num_rows, 100);
    assert_eq!(decoded.pages[0].min_max, PageMinMax::None);

    // Unknown incompat_flags bit must fail explicitly.
    let mut bad_flags = buf.clone();
    bad_flags[8..10].copy_from_slice(&(1u16 << 15).to_le_bytes());
    let err = PageIndex::decode(&bad_flags, 1, 16).unwrap_err();
    assert!(err.message.contains("incompatible flags"));

    // Unknown version must fail explicitly.
    let mut bad_ver = buf;
    bad_ver[4..6].copy_from_slice(&2u16.to_le_bytes());
    let err = PageIndex::decode(&bad_ver, 1, 16).unwrap_err();
    assert!(err.message.contains("page index version 2"));

    // Roundtrip normal PGI1 entry with Bytes truncation flags.
    let idx = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 10,
            uncompressed_len: 10,
            crc32: 1,
            num_rows: 10,
            null_count: 0,
            layout: PageLayout::Single {
                encoding: PageEncoding::Plain,
                codec: PageCodec::None,
            },
            min_max: PageMinMax::Bytes {
                lo: b"abc".to_vec(),
                hi: b"xyz".to_vec(),
                truncated_flags: 0,
            },
            length_range: None,
        }],
        split_offsets: false,
    };
    let enc = idx.encode().unwrap();
    let dec = PageIndex::decode(&enc, 1, 10).unwrap();
    assert_eq!(dec.pages[0].min_max, idx.pages[0].min_max);
}

#[test]
fn page_index_encode_rejects_oversized_stats_block_instead_of_truncating() {
    use goose_lakehouse::goose_format::paged::PageCodec;
    use goose_lakehouse::goose_format::paged::PageEntry;
    use goose_lakehouse::goose_format::paged::PageLayout;
    use goose_lakehouse::goose_format::paged::PageMinMax;
    use goose_lakehouse::goose_format::paged::SubBlockEntry;

    let page = |sub_blocks: usize, bound_len: usize| PageEntry {
        rel_offset: 0,
        compressed_len: 0,
        uncompressed_len: 0,
        crc32: 0,
        num_rows: 0,
        null_count: 0,
        layout: PageLayout::SubBlocks(
            (0..sub_blocks)
                .map(|i| SubBlockEntry {
                    rel_offset: i as u32,
                    compressed_len: 1,
                    uncompressed_len: 1,
                    crc32: 0,
                    num_rows: 1,
                    codec: PageCodec::None,
                })
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        ),
        min_max: PageMinMax::Bytes {
            lo: vec![b'a'; bound_len],
            hi: vec![b'z'; bound_len],
            truncated_flags: 0,
        },
        length_range: None,
    };
    // The min/max record (4,009 bytes) and the sub-block directory (63,005 bytes) each fit a
    // `u16` length, but their 67,014-byte stats block does not.
    let fits = PageIndex {
        pages: vec![page(3_000, 0)],
        split_offsets: false,
    };
    assert!(fits.encode().is_ok());
    let oversized = PageIndex {
        pages: vec![page(3_000, 2_000)],
        split_offsets: false,
    };
    let err = oversized.encode().unwrap_err();
    assert_eq!(err.kind, goose_format::FormatErrorKind::Internal);
    assert!(err.message.contains("stats block"), "{}", err.message);
    // A directory whose own record exceeds the limit is rejected rather than dropped.
    let too_many = PageIndex {
        pages: vec![page(4_000, 0)],
        split_offsets: false,
    };
    let err = too_many.encode().unwrap_err();
    assert!(err.message.contains("4000 sub-blocks"), "{}", err.message);
}

#[test]
fn extension_type_fallback_kv_metadata_and_advisory_write_options() {
    use goose_format::schema::PhysicalType;
    use goose_lakehouse::goose_format::schema::GooseField;
    use goose_lakehouse::goose_format::schema::GooseLogicalType;
    use goose_lakehouse::goose_format::schema::GooseSchema;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ext.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]);
    let data = batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(2)],
            vec![
                ScalarValue::Binary(vec![0x01, 0x02, 0x03]),
                ScalarValue::Binary(vec![0x04, 0x05, 0x06]),
            ],
        ],
    );
    write_single(&path, &schema, std::slice::from_ref(&data));
    // Attach file-, field-, and column-chunk-level KV metadata, an unknown Extension logical type
    // on `payload` backed by Binary, and an unrecognized write hint.
    rewrite_v3_footer(&path, |f| {
        f.metadata.insert("file.owner".into(), "goose".into());
        f.metadata.insert("sort_key".into(), "id".into());
        f.schema.fields[1].logical_type = GooseLogicalType::Extension {
            name: "geo.wkb.v99".into(),
            metadata: Some("crs=EPSG:4326".into()),
        };
        f.schema.fields[1]
            .metadata
            .insert("unit".into(), "wkb".into());
        f.stripes[0].columns[1]
            .metadata
            .insert("custom_stat".into(), "ok".into());
        f.options.compression = Some("future_codec_v9".into());
    });

    // Reopen: unknown write option warns & ignores, unknown Extension reads as Binary,
    // and all KV metadata roundtrip intact!
    let reopened = inspect(&path);
    let view = reopened.view();
    assert_eq!(
        view.metadata.get("file.owner").map(String::as_str),
        Some("goose")
    );
    assert_eq!(
        view.metadata.get("sort_key").map(String::as_str),
        Some("id")
    );
    assert_eq!(
        view.schema.fields[1]
            .metadata
            .get("unit")
            .map(String::as_str),
        Some("wkb")
    );
    let got = scan(&reopened.open_table("geo"));
    assert_eq!(got, [data]);

    // Nested List type in flat-table schema converter fails explicitly as unsupported (never
    // panics).
    let list_schema = GooseSchema {
        fields: vec![GooseField {
            id: 1,
            name: "tags".into(),
            physical_type: PhysicalType::UInt64,
            logical_type: GooseLogicalType::List,
            nullable: true,
            metadata: BTreeMap::new(),
        }],
        metadata: BTreeMap::new(),
    };
    let err =
        goose_lakehouse::test_utils::goose_db::codec::goose_schema_to_ir(&list_schema).unwrap_err();
    assert!(err.message.contains("Unsupported Goose nested type List"));
}

#[test]
fn mixed_stripe_filter_on_non_paged_column_returns_matching_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed.goose");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]);
    let n = 5_000usize;
    let ks: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let vs: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("val-{i}")))
        .collect();
    let data = batch(&schema, &[ks, vs]);
    // Column `k` uses `Plain` pages, column `v` uses adaptive pages -> mixed page encodings.
    let mut fragment = GooseFragment::new(
        Cursor::new(Vec::new()),
        &schema,
        &GooseWriteOptions {
            column_options: [(
                "k".into(),
                GooseColumnWriteOptions {
                    encoding: Some("plain".into()),
                    compression: None,
                },
            )]
            .into(),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    fragment.write_batch(&data).unwrap();
    std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();

    let src = inspect(&path).open_table("data");
    let filter = goose_ir::col("k").eq(Expr::Literal(ScalarValue::Int64(4_500)));
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[filter], 4096))
        .unwrap();
    let rows: Vec<RowVector> = morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 4096).unwrap())
        .map(|b| b.compact())
        .filter(|b| b.num_rows > 0)
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].num_rows, 1);
    assert_eq!(rows[0].get_row(0)[1], ScalarValue::Utf8("val-4500".into()));
}

#[test]
fn table_level_hll_merges_accurately_across_stripes_and_timestamps_store_nanos() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hll_ts.goose");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("ts", DataType::TimestampMicros, false),
    ]);
    // Each sparse key occurs twice. The row and domain bounds both exceed the true NDV.
    let mut all_batches = Vec::new();
    for s in 0..4usize {
        let mut ks = Vec::with_capacity(5_000);
        let mut ts = Vec::with_capacity(5_000);
        for i in 0..5_000usize {
            let key = (i * 4 + s) as i64;
            ks.push(ScalarValue::Int64((key % 10_000) * 10));
            ts.push(ScalarValue::TimestampMicros(
                1_700_000_000_000_000 + key * 100,
            ));
        }
        let b = batch(&schema, &[ks, ts]);
        all_batches.push(b);
    }
    write_multi_stripe(&path, &schema, &all_batches, GooseWriteOptions::default());
    let db = inspect(&path);
    let src = db.open_table("t");
    let ndv = src.distinct_estimate("k").unwrap();
    assert_eq!(ndv.upper_bound(), Some(20_000));
    assert!(matches!(ndv.point(), Some(9_000..=11_000)), "{ndv:?}");
    // Verify TimestampMicros roundtrip & pruning via Unix nanoseconds on disk!
    let expected = RowVector::concat(Arc::new(schema), &all_batches).unwrap();
    let got = RowVector::concat(Arc::new(src.schema().clone()), &scan(&src)).unwrap();
    assert_eq!(got, expected);

    let target_ts = 1_700_000_000_000_000i64 + 19_999 * 100;
    let filter = goose_ir::col("ts").eq(Expr::Literal(ScalarValue::TimestampMicros(target_ts)));
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[filter], 4096))
        .unwrap();
    let matched: usize = morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(matched, 1);
}

#[test]
fn decimal_scale_mismatch_and_int32_rf_never_unsoundly_prune_page() {
    use goose_function::predicate::EarlyPredicate;
    use goose_lakehouse::goose_format::paged::PageCodec;
    use goose_lakehouse::goose_format::paged::PageEncoding;
    use goose_lakehouse::goose_format::paged::PageEntry;
    use goose_lakehouse::goose_format::paged::PageLayout;
    use goose_lakehouse::goose_format::paged::PageMinMax;

    let entry = PageEntry {
        rel_offset: 0,
        compressed_len: 16,
        uncompressed_len: 16,
        crc32: 0,
        num_rows: 100,
        null_count: 0,
        layout: PageLayout::Single {
            encoding: PageEncoding::ForBitPack,
            codec: PageCodec::None,
        },
        min_max: PageMinMax::I128(100, 200),
        length_range: None,
    };
    let dec_col = DataType::Decimal(18, 2);
    // Different scale (scale 0 vs column scale 2) must NOT prune.
    let mismatch_pred = EarlyPredicate::Cmp {
        op: goose_ir::BinaryOp::Eq,
        lit: ScalarValue::Decimal128(1, 18, 0),
    };
    assert!(!page_pruned_by_predicates(
        &entry,
        &dec_col,
        &[mismatch_pred]
    ));

    // Int32 RuntimeFilter on a Decimal column must NOT prune.
    let i32_rf = RuntimeFilter::from_i32_keys("amt", &[1]);
    assert!(!page_pruned_by_predicates(
        &entry,
        &dec_col,
        &[EarlyPredicate::Runtime(i32_rf)]
    ));
}

#[test]
fn multi_file_table_source_merges_exact_length_stats_and_falls_back_on_old_files() {
    use goose_ir::ColumnLengthStats;

    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Binary, true),
        Field::new("v", DataType::Variant, true),
    ]);
    let v_str = |s: &str| ScalarValue::Variant(goose_ir::VariantValue::string(s).unwrap());

    // File 1: pure ASCII + Binary + Variant
    let p1 = dir.path().join("f1.goose");
    let b1 = batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(2)],
            vec![
                ScalarValue::Utf8("hello".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
            vec![
                ScalarValue::Binary(vec![0x01, 0x02]),
                ScalarValue::Binary(vec![0x03, 0x04, 0x05, 0x06]),
            ],
            vec![v_str("alpha"), ScalarValue::Null(DataType::Variant)],
        ],
    );
    write_single(&p1, &schema, &[b1]);

    // File 2: multibyte UTF-8 + >64B string (truncating PageMinMax::Bytes) + all-null Binary
    let p2 = dir.path().join("f2.goose");
    let long_str = "x".repeat(90);
    let b2 = batch(
        &schema,
        &[
            vec![ScalarValue::Int64(3), ScalarValue::Int64(4)],
            vec![ScalarValue::Utf8("中".into()), ScalarValue::Utf8(long_str)],
            vec![
                ScalarValue::Null(DataType::Binary),
                ScalarValue::Null(DataType::Binary),
            ],
            vec![v_str("beta"), v_str("ok")],
        ],
    );
    write_single(&p2, &schema, &[b2]);

    // File 3: all-null `s` and `b`
    let p3 = dir.path().join("f3.goose");
    let b3 = batch(
        &schema,
        &[
            vec![ScalarValue::Int64(5)],
            vec![ScalarValue::Null(DataType::Utf8)],
            vec![ScalarValue::Null(DataType::Binary)],
            vec![ScalarValue::Null(DataType::Variant)],
        ],
    );
    write_single(&p3, &schema, &[b3]);

    // File 4: zero-row file
    let p4 = dir.path().join("f4.goose");
    write_single(&p4, &schema, &[]);

    // Single-file check: Int64 and Variant return None; Utf8 and Binary return exact stats.
    let s1 = inspect(&p1).open_table("t1");
    assert_eq!(s1.column_length_stats("id"), None);
    assert_eq!(s1.column_length_stats("v"), None);
    assert_eq!(
        s1.column_length_stats("s"),
        Some(ColumnLengthStats {
            min_byte_len: 5,
            max_byte_len: 5,
            min_char_len: 5,
            max_char_len: 5,
            total_rows: 2,
            null_count: 1,
            has_non_null: true,
            all_ascii: true,
            exact: true,
        })
    );

    // Multi-file merge (f1 + f2 + f3 all-null + f4 zero-row): neutral merge keeps exact bounds!
    let merged = GooseTableSource::open_locations(
        "t_merged",
        vec![
            p1.to_string_lossy().into_owned(),
            p2.to_string_lossy().into_owned(),
            p3.to_string_lossy().into_owned(),
            p4.to_string_lossy().into_owned(),
        ],
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(merged.column_length_stats("id"), None);
    assert_eq!(merged.column_length_stats("v"), None);
    assert_eq!(
        merged.column_length_stats("s"),
        Some(ColumnLengthStats {
            min_byte_len: 3, // "中" is 3 bytes
            max_byte_len: 90,
            min_char_len: 1, // "中" is 1 char
            max_char_len: 90,
            total_rows: 5,
            null_count: 2,
            has_non_null: true,
            all_ascii: false,
            exact: true,
        })
    );
    assert_eq!(
        merged.column_length_stats("b"),
        Some(ColumnLengthStats {
            min_byte_len: 2,
            max_byte_len: 4,
            min_char_len: 2,
            max_char_len: 4,
            total_rows: 5,
            null_count: 3,
            has_non_null: true,
            all_ascii: false,
            exact: true,
        })
    );

    // All-null + zero-row merge stays exact with has_non_null = false.
    let empty_merged = GooseTableSource::open_locations(
        "t_empty",
        vec![
            p3.to_string_lossy().into_owned(),
            p4.to_string_lossy().into_owned(),
        ],
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(
        empty_merged.column_length_stats("s"),
        Some(ColumnLengthStats {
            min_byte_len: 0,
            max_byte_len: 0,
            min_char_len: 0,
            max_char_len: 0,
            total_rows: 1,
            null_count: 1,
            has_non_null: false,
            all_ascii: true,
            exact: true,
        })
    );

    // Mixing with an older file lacking `goose.length_stats.v1` returns None (non-foldable).
    let p_old = dir.path().join("f_old.goose");
    std::fs::copy(&p1, &p_old).unwrap();
    rewrite_v3_footer(&p_old, |_| {});
    let old_only = inspect(&p_old).open_table("t_old");
    assert_eq!(old_only.column_length_stats("s"), None);
    let mixed_old = GooseTableSource::open_locations(
        "t_mixed_old",
        vec![
            p1.to_string_lossy().into_owned(),
            p_old.to_string_lossy().into_owned(),
        ],
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(mixed_old.column_length_stats("s"), None);
    assert_eq!(mixed_old.column_length_stats("b"), None);
}
