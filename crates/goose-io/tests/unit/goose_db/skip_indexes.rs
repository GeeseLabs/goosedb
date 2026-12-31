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

/// Serves one object from memory and counts length requests (HEAD) and GETs separately.
/// A suffix read counts as one GET, as it does on stores that serve `Range: bytes=-N`.
struct RootOpenStore {
    bytes: Bytes,
    suffix_reads: bool,
    heads: std::sync::atomic::AtomicUsize,
    gets: std::sync::atomic::AtomicUsize,
}

impl RootOpenStore {
    fn requests(&self) -> (usize, usize) {
        (
            self.heads.load(Ordering::SeqCst),
            self.gets.load(Ordering::SeqCst),
        )
    }
}

impl ObjectStore for RootOpenStore {
    fn file_len<'a>(
        &'a self,
        _key: &'a str,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move {
            self.heads.fetch_add(1, Ordering::SeqCst);
            Ok(self.bytes.len() as u64)
        })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            self.gets.fetch_add(1, Ordering::SeqCst);
            let start = start as usize;
            Ok(self.bytes.slice(start..start + len))
        })
    }

    fn try_read_suffix_with_metadata<'a>(
        &'a self,
        _key: &'a str,
        max_bytes: usize,
    ) -> goose_io::object_store::BoxFuture<
        'a,
        exn::Result<Option<(goose_io::ObjectReadMetadata, Bytes)>, IoError>,
    > {
        Box::pin(async move {
            if !self.suffix_reads {
                return Ok(None);
            }
            self.gets.fetch_add(1, Ordering::SeqCst);
            let start = self.bytes.len().saturating_sub(max_bytes);
            Ok(Some((
                goose_io::ObjectReadMetadata {
                    length: self.bytes.len() as u64,
                    version: None,
                },
                self.bytes.slice(start..),
            )))
        })
    }
}

fn hex_label(row: u64) -> String {
    // SplitMix64 keeps the strings deterministic and poorly compressible.
    let mut state = row.wrapping_add(0x9e37_79b9_7f4a_7c15);
    (0..4)
        .map(|_| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            format!("{:016x}", z ^ (z >> 31))
        })
        .collect()
}

/// Writes table `t(id, label)` and returns its rows in write order.
fn write_hex_table(path: &Path, rows: usize, stripe_rows: Option<usize>) -> Vec<Vec<ScalarValue>> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    let ids: Vec<_> = (0..rows as i64).map(ScalarValue::Int64).collect();
    let labels: Vec<_> = (0..rows as u64)
        .map(|row| ScalarValue::Utf8(hex_label(row)))
        .collect();
    let data = batch(&schema, &[ids.clone(), labels.clone()]);
    let opts = GooseWriteOptions {
        stripe_rows,
        ..GooseWriteOptions::default()
    };
    write_goose_file(path, &schema, &[data], opts, &[], SinkWriteMode::Overwrite).unwrap();
    ids.into_iter()
        .zip(labels)
        .map(|(id, label)| vec![id, label])
        .collect()
}

/// Opens `path` through a counting store and returns the (HEAD, GET) requests of the open.
fn remote_open_requests(
    path: &Path,
    suffix_reads: bool,
    expected: &[Vec<ScalarValue>],
) -> (usize, usize) {
    let store = Arc::new(RootOpenStore {
        bytes: Bytes::from(std::fs::read(path).unwrap()),
        suffix_reads,
        heads: Default::default(),
        gets: Default::default(),
    });
    let file = GooseFile::open_with_store("s3://bucket/root_open.goose", store.clone()).unwrap();
    let requests = store.requests();
    let source = file.open_table("t");
    assert_eq!(scanned_rows(&source), expected);
    requests
}

#[test]
fn remote_open_reads_trailer_and_footer_with_one_suffix_get() {
    let dir = tempfile::tempdir().unwrap();
    let trailer_of = |path: &Path| {
        let bytes = std::fs::read(path).unwrap();
        FileTrailer::decode(&bytes, bytes.len() as u64).unwrap()
    };

    // A file shorter than the 64 KiB tail: the suffix holds the whole object.
    let small = dir.path().join("small.goose");
    let small_rows = write_hex_table(&small, 16, None);
    assert!(std::fs::metadata(&small).unwrap().len() < DEFAULT_TAIL_READ_BYTES);
    // A file longer than the 64 KiB tail whose footer fits inside it.
    let large = dir.path().join("large.goose");
    let large_rows = write_hex_table(&large, 24_576, Some(512));
    assert!(std::fs::metadata(&large).unwrap().len() > DEFAULT_TAIL_READ_BYTES);
    assert!(
        u64::from(trailer_of(&large).footer_comp_len) + (FILE_TRAILER_BYTES as u64)
            < DEFAULT_TAIL_READ_BYTES
    );
    // A file whose footer exceeds the 64 KiB tail needs one extra range GET.
    let wide = dir.path().join("wide_footer.goose");
    let wide_rows = write_hex_table(&wide, 2_000, Some(512));
    rewrite_v3_footer(&wide, |f| {
        f.metadata
            .insert("padding".into(), (0..10_000).map(hex_label).collect());
    });
    assert!(u64::from(trailer_of(&wide).footer_comp_len) > DEFAULT_TAIL_READ_BYTES);

    for (path, rows, extra_gets) in [
        (&small, &small_rows, 0),
        (&large, &large_rows, 0),
        (&wide, &wide_rows, 1),
    ] {
        assert_eq!(
            local_rows_of(path),
            *rows,
            "local parity for {}",
            path.display()
        );
        assert_eq!(
            remote_open_requests(path, true, rows),
            (0, 1 + extra_gets),
            "suffix open of {}",
            path.display()
        );
        assert_eq!(
            remote_open_requests(path, false, rows),
            (1, 1 + extra_gets),
            "HEAD + range open of {}",
            path.display()
        );
    }
}

fn local_rows_of(path: &Path) -> Vec<Vec<ScalarValue>> {
    scanned_rows(&inspect(path).open_table("t"))
}

/// Rewrites the v3 footer with every column chunk passed through `edit`.
fn rewrite_chunk_metas(path: &Path, edit: impl Fn(&mut ColumnChunkMeta)) {
    rewrite_v3_footer(path, |f| {
        for stripe in &mut f.stripes {
            for col in &mut stripe.columns {
                edit(col);
            }
        }
    });
}

/// 8 pages of 4,096 rows. `cat` cycles through 16 dictionary values in every page, except that
/// rows `i % 64 == 5` of page 2 hold `c07x`, and rows `i % 97 == 3` are NULL.
fn page_dict_batch() -> (Schema, RowVector, Vec<Option<String>>) {
    let schema = Schema::new(vec![
        Field::new("cat", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 8 * 4_096;
    let cats: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 97 == 3 {
                None
            } else if i / 4_096 == 2 && i % 64 == 5 {
                Some("c07x".to_string())
            } else {
                Some(format!("c{:02}", i % 16))
            }
        })
        .collect();
    let cat_values = cats
        .iter()
        .map(|c| match c {
            Some(s) => ScalarValue::Utf8(s.clone()),
            None => ScalarValue::Null(DataType::Utf8),
        })
        .collect();
    let vs = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let data = batch(&schema, &[cat_values, vs]);
    (schema, data, cats)
}

/// One stripe holding `page_dict_batch`.
fn page_dict_table(path: &Path) -> (Schema, Vec<Option<String>>) {
    let (schema, data, cats) = page_dict_batch();
    write_single(path, &schema, std::slice::from_ref(&data));
    (schema, cats)
}

/// Scans `file` with `filters` through `read_morsel`, or through the morsel cursor when `cursor`,
/// and returns the number of selected rows and the scan's metrics.
fn dict_scan(
    file: &GooseFile,
    projection: Option<&[usize]>,
    filters: &[Expr],
    cursor: bool,
) -> (usize, GooseScanMetrics) {
    dict_scan_source(&file.open_table("t"), projection, filters, cursor)
}

fn dict_scan_source(
    src: &GooseTableSource,
    projection: Option<&[usize]>,
    filters: &[Expr],
    cursor: bool,
) -> (usize, GooseScanMetrics) {
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            projection, filters, 4096,
        ))
        .unwrap();
    let mut rows = 0;
    for m in &morsels {
        if !cursor {
            let batches = src.read_morsel(m, 4096).unwrap();
            rows += batches.iter().map(RowVector::active_rows).sum::<usize>();
            continue;
        }
        let mut cur = src
            .open_morsel_cursor(m, 4096, usize::MAX)
            .unwrap()
            .unwrap();
        loop {
            match cur.poll_next_batch().unwrap() {
                goose_vector::MorselPoll::Batch(b) => rows += b.active_rows(),
                goose_vector::MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
                goose_vector::MorselPoll::Done => break,
            }
        }
    }
    (rows, src.scan_metrics())
}

#[test]
fn page_dict_bitmap_reads_only_pages_holding_selected_codes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page_dict.goose");
    let (_, cats) = page_dict_table(&path);
    let needle_rows: Vec<ScalarValue> = (0..cats.len())
        .filter(|&i| cats[i].as_deref() == Some("c07x"))
        .map(|i| ScalarValue::Int64(i as i64))
        .collect();
    assert!(!needle_rows.is_empty());

    let db = inspect(&path);
    let col = db.view().stripe(0).unwrap().column(0).unwrap();
    let paged = col.paged_meta().unwrap();
    assert!(paged.dict.is_some());
    assert_eq!(paged.page_count, 8);
    // 17 dictionary codes x one byte per code for 8 pages.
    assert_eq!(
        col.page_dict_mask_span().map(|s| s.compressed_len),
        Some(17)
    );
    assert!(col.bloom_span().is_none());

    // Every page's zone map spans `c07x`, so only the bitmap can skip pages 0, 1 and 3..=7.
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    let src = db.open_table("t");
    let (rows, _) = scan_values(&src, std::slice::from_ref(&eq), 1);
    assert_eq!(rows, needle_rows);
    let metrics = src.scan_metrics();
    assert_eq!((metrics.total_pages, metrics.pruned_pages), (8, 7));

    let in_list = Expr::InList {
        expr: Box::new(goose_ir::col("cat")),
        list: vec![utf8_lit("c07x"), utf8_lit("c99")],
        negated: false,
    };
    let src = db.open_table("t");
    let (rows, _) = scan_values(&src, std::slice::from_ref(&in_list), 1);
    assert_eq!(rows, needle_rows);
    assert_eq!(src.scan_metrics().pruned_pages, 7);

    // A value present in every page skips nothing.
    let src = db.open_table("t");
    let (rows, _) = scan_values(&src, &[goose_ir::col("cat").eq(utf8_lit("c03"))], 0);
    let expected = cats.iter().filter(|c| c.as_deref() == Some("c03")).count();
    assert_eq!(rows.len(), expected);
    assert_eq!(src.scan_metrics().pruned_pages, 0);
}

fn null_selecting_dictionary_filters() -> [Expr; 4] {
    let distinct = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsDistinctFrom,
        utf8_lit("c07x"),
    );
    let not_distinct_null = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        Expr::Literal(ScalarValue::Null(DataType::Utf8)),
    );
    let or_null = goose_ir::binary(
        goose_ir::col("cat").eq(utf8_lit("c07x")),
        goose_ir::BinaryOp::Or,
        goose_ir::is_null(goose_ir::col("cat")),
    );
    [
        goose_ir::is_null(goose_ir::col("cat")),
        not_distinct_null,
        distinct,
        or_null,
    ]
}

#[test]
fn null_selecting_predicates_never_skip_dictionary_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page_dict_nulls.goose");
    let (_, cats) = page_dict_table(&path);
    let db = inspect(&path);
    let null_rows = cats.iter().filter(|c| c.is_none()).count();
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();

    let [is_null, not_distinct_null, distinct, or_null] = null_selecting_dictionary_filters();
    // The two NULL tests are exact. The remaining predicates are evaluated above the scan.
    for (filter, expected) in [
        (is_null, null_rows),
        (not_distinct_null, null_rows),
        (distinct, cats.len()),
        (or_null, cats.len()),
    ] {
        let src = db.open_table("t");
        let (rows, _) = scan_values(&src, std::slice::from_ref(&filter), 0);
        assert_eq!(rows.len(), expected, "{filter:?}");
        assert_eq!(
            rows.iter().filter(|v| v.is_null()).count(),
            null_rows,
            "{filter:?}"
        );
        assert_eq!(src.scan_metrics().pruned_pages, 0, "{filter:?}");
    }

    // `= c07x AND IS NOT NULL` rejects NULL and still skips the seven pages without the code.
    let src = db.open_table("t");
    let filters = [
        goose_ir::col("cat").eq(utf8_lit("c07x")),
        Expr::IsNotNull(Box::new(goose_ir::col("cat"))),
    ];
    let (rows, _) = scan_values(&src, &filters, 0);
    assert_eq!(rows.len(), needle_rows);
    assert_eq!(src.scan_metrics().pruned_pages, 7);
}

/// Four stripes of 4,096 rows; stripe `s` holds `id = 8 * i + s` and `name = user-{id:06}`, so
/// every stripe's zone map spans the same range. Rows `i % 50 == 7` have a NULL name.
fn bloom_table(path: &Path) -> Schema {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    let mut batches = Vec::with_capacity(4);
    for s in 0..4i64 {
        let ids: Vec<i64> = (0..4_096).map(|i| 8 * i + s).collect();
        let names = ids
            .iter()
            .map(|&id| {
                if (id / 8) % 50 == 7 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("user-{id:06}"))
                }
            })
            .collect();
        let ids = ids.into_iter().map(ScalarValue::Int64).collect();
        batches.push(batch(&schema, &[ids, names]));
    }
    write_multi_stripe(path, &schema, &batches, GooseWriteOptions::default());
    schema
}

#[test]
fn full_size_unique_and_dictionary_stripe_blooms() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full-stripe.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("cat", DataType::Utf8, false),
    ]);
    let rows = 131_072;
    let data = batch(
        &schema,
        &[
            (0..rows).map(|i| ScalarValue::Int64(i * 2)).collect(),
            (0..rows)
                .map(|i| ScalarValue::Utf8(format!("k{:02}", i % 32)))
                .collect(),
        ],
    );
    write_single(&path, &schema, &[data]);
    let db = inspect(&path);
    let table = db.view();
    assert_eq!(table.num_stripes(), 1);
    let stripe = table.stripe(0).unwrap();
    assert!(
        stripe
            .column(0)
            .unwrap()
            .bloom_span()
            .unwrap()
            .compressed_len
            > 32 << 10
    );
    let cat = stripe.column(1).unwrap();
    assert!(cat.paged_meta().unwrap().dict.is_some());
    assert_eq!(cat.bloom_span().unwrap().compressed_len, 8 + 2 * 32);
    let src = db.open_table("t");
    for (name, present, absent) in [
        ("id", ScalarValue::Int64(2), ScalarValue::Int64(1)),
        (
            "cat",
            ScalarValue::Utf8("k01".into()),
            ScalarValue::Utf8("k00x".into()),
        ),
    ] {
        let eq = |v| goose_ir::col(name).eq(Expr::Literal(v));
        assert_eq!(scan_values(&src, &[eq(absent)], 0).1.pruned_files, 1);
        assert!(!scan_values(&src, &[eq(present)], 0).0.is_empty());
    }
}

#[test]
fn stripe_bloom_filters_skip_stripes_without_probed_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bloom.goose");
    bloom_table(&path);
    let db = inspect(&path);
    let table = db.view();
    assert_eq!(table.num_stripes(), 4);
    for s in 0..4 {
        let stripe = table.stripe(s).unwrap();
        for c in 0..2 {
            let col = stripe.column(c).unwrap();
            assert!(col.paged_meta().unwrap().dict.is_none());
            assert!(col.bloom_span().is_some(), "stripe {s} column {c}");
            assert!(col.page_dict_mask_span().is_none());
        }
    }

    let id = |v: i64| Expr::Literal(ScalarValue::Int64(v));
    let cases = [
        (goose_ir::col("id").eq(id(8 * 100 + 2)), vec![802], 3),
        (
            Expr::InList {
                expr: Box::new(goose_ir::col("id")),
                list: vec![id(8 * 100 + 2), id(8 * 7 + 1), id(8 * 9 + 5)],
                negated: false,
            },
            vec![57, 802],
            2,
        ),
        (
            goose_ir::col("name").eq(utf8_lit("user-000803")),
            vec![803],
            3,
        ),
        (
            Expr::InList {
                expr: Box::new(goose_ir::col("name")),
                list: vec![utf8_lit("user-000016"), utf8_lit("user-000017")],
                negated: false,
            },
            vec![16, 17],
            2,
        ),
        // Inside every zone map but absent from all stripes.
        (goose_ir::col("id").eq(id(8 * 10 + 5)), vec![], 4),
    ];
    for (filter, expected, pruned) in cases {
        let src = db.open_table("u");
        let (mut rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 0);
        rows.sort_by_key(|v| v.as_integer());
        let expected: Vec<ScalarValue> = expected.into_iter().map(ScalarValue::Int64).collect();
        assert_eq!(rows, expected, "{filter:?}");
        assert_eq!(
            (stats.total_files, stats.pruned_files),
            (4, pruned),
            "{filter:?}"
        );
    }

    // NULL-selecting predicates never prune stripes by Bloom filter.
    let null_names = 4 * (0..4_096).filter(|i| i % 50 == 7).count();
    let or_null = goose_ir::binary(
        goose_ir::col("name").eq(utf8_lit("user-000803")),
        goose_ir::BinaryOp::Or,
        goose_ir::is_null(goose_ir::col("name")),
    );
    let not_distinct_null = goose_ir::binary(
        goose_ir::col("name"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        Expr::Literal(ScalarValue::Null(DataType::Utf8)),
    );
    for filter in [
        goose_ir::is_null(goose_ir::col("name")),
        or_null,
        not_distinct_null,
    ] {
        let src = db.open_table("u");
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 1);
        assert_eq!(
            rows.iter().filter(|v| v.is_null()).count(),
            null_names,
            "{filter:?}"
        );
        assert_eq!(stats.pruned_files, 0, "{filter:?}");
    }
}

/// Overwrites the bytes of every external Bloom filter in `path` with `corrupt` and, when
/// `reseal`, records the checksum of the new bytes in the footer.
fn corrupt_bloom_bytes(path: &Path, corrupt: fn(&mut [u8]), reseal: bool) {
    let db = inspect(path);
    let mut image = std::fs::read(path).unwrap();
    let mut crcs = BTreeMap::new();
    let tv = db.view();
    for s in 0..tv.num_stripes() {
        let stripe = tv.stripe(s).unwrap();
        for c in 0..stripe.num_columns() {
            let span = stripe.column(c).unwrap().bloom_span().unwrap();
            let bytes = &mut image
                [span.offset as usize..span.offset as usize + span.compressed_len as usize];
            corrupt(bytes);
            crcs.insert(span.offset, crc32fast::hash(bytes));
        }
    }
    std::fs::write(path, image).unwrap();
    if reseal {
        rewrite_chunk_metas(path, |col| {
            if let Some(span) = &mut col.bloom {
                span.crc32 = crcs[&span.offset];
            }
        });
    }
}

#[test]
fn disordered_skip_index_spans_fail_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unordered.goose");
    let (schema, data, _) = page_dict_batch();
    write_multi_stripe(
        &path,
        &schema,
        &[data.clone(), data],
        GooseWriteOptions::default(),
    );
    let file = inspect(&path);
    let view = file.view();
    let raw_valid = view.raw_footer_bytes().to_vec();
    for bloom in [true, false] {
        let archived = view.archived_footer();
        let batch = &archived.stripes;
        let matching: Vec<_> = batch
            .streams
            .iter()
            .filter(|s| {
                let kind = goose_format::stripe::StreamKind::from_u16(s.kind.to_native());
                if bloom {
                    kind == Some(goose_format::stripe::StreamKind::BloomFilter)
                } else {
                    kind == Some(goose_format::stripe::StreamKind::PageDictMask)
                }
            })
            .collect();
        assert_eq!(matching.len(), 2);
        let base_ptr = view.raw_footer_bytes().as_ptr() as usize;
        let a_off = (matching[0] as *const _ as usize) - base_ptr;
        let b_off = (matching[1] as *const _ as usize) - base_ptr;
        let entry_len = std::mem::size_of_val(matching[0]);
        let mut payload = raw_valid.clone();
        let a_bytes = payload[a_off..a_off + entry_len].to_vec();
        let b_bytes = payload[b_off..b_off + entry_len].to_vec();
        payload[a_off..a_off + entry_len].copy_from_slice(&b_bytes);
        payload[b_off..b_off + entry_len].copy_from_slice(&a_bytes);
        rewrite_v3_raw_footer(&path, &payload);
        let db = inspect(&path);
        let table = db.view();
        for s in 0..2 {
            let stripe = table.stripe(s).unwrap();
            if bloom {
                assert!(stripe.column(1).unwrap().bloom_span().is_none());
            } else {
                assert!(stripe.column(0).unwrap().page_dict_mask_span().is_none());
            }
        }
        let eq = goose_ir::col("v").eq(Expr::Literal(ScalarValue::Int64(42)));
        let src = db.open_table("t");
        assert_eq!(
            scan_values(&src, &[eq], 1).0,
            vec![ScalarValue::Int64(42); 2]
        );
    }
}

#[test]
fn corrupt_skip_indexes_fail_open_without_dropping_rows() {
    /// Applies `edit` to the chunk's Bloom filter and page-level dictionary bitmap spans.
    fn spans(col: &mut ColumnChunkMeta, edit: impl Fn(&mut BlockSpan)) {
        for span in [&mut col.bloom, &mut col.page_dict_mask]
            .into_iter()
            .flatten()
        {
            edit(span);
        }
    }
    type Edit = fn(&mut ColumnChunkMeta);
    let edits: [(&str, Edit); 7] = [
        ("truncated", |c| {
            spans(c, |s| {
                s.compressed_len -= 1;
                s.uncompressed_len -= 1;
            })
        }),
        ("extended", |c| {
            spans(c, |s| {
                s.compressed_len += 32;
                s.uncompressed_len += 32;
            })
        }),
        ("shifted", |c| spans(c, |s| s.offset += 8)),
        ("bad-checksum", |c| spans(c, |s| s.crc32 ^= 1)),
        ("past-committed-data", |c| spans(c, |s| s.offset = 1 << 40)),
        ("offset-overflow", |c| spans(c, |s| s.offset = u64::MAX - 4)),
        ("removed", |c| {
            c.page_dict_mask = None;
            c.bloom = None;
        }),
    ];
    let check_bloom = |path: &Path, label: &str| {
        let db = inspect(path);
        let src = db.open_table("u");
        let filter = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(802)));
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 0);
        assert_eq!(rows, vec![ScalarValue::Int64(802)], "{label}");
        assert_eq!(stats.pruned_files, 0, "{label}");
    };
    for (label, edit) in edits {
        let dir = tempfile::tempdir().unwrap();
        let dict_path = dir.path().join("dict_corrupt.goose");
        let (_, cats) = page_dict_table(&dict_path);
        let bloom_path = dir.path().join("bloom_corrupt.goose");
        bloom_table(&bloom_path);
        rewrite_chunk_metas(&dict_path, edit);
        rewrite_chunk_metas(&bloom_path, edit);

        // Every edit leaves the bitmap absent, so no page is skipped and no row is lost.
        let db = inspect(&dict_path);
        let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
        let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
        for cursor in [false, true] {
            let (rows, metrics) = dict_scan(&db, None, std::slice::from_ref(&eq), cursor);
            assert_eq!(rows, needle_rows, "{label} cursor={cursor}");
            assert_eq!(metrics.pruned_pages, 0, "{label} cursor={cursor}");
        }
        check_bloom(&bloom_path, label);
    }

    // Bitmap bytes that no longer match their checksum read as absent. Trusted, the cleared
    // bitmap would skip every page and drop the matching rows.
    let dir = tempfile::tempdir().unwrap();
    let dict_path = dir.path().join("dict_bytes.goose");
    let (_, cats) = page_dict_table(&dict_path);
    let span = inspect(&dict_path)
        .view()
        .stripe(0)
        .unwrap()
        .column(0)
        .unwrap()
        .page_dict_mask_span()
        .unwrap();
    let mut image = std::fs::read(&dict_path).unwrap();
    image[span.offset as usize..][..span.compressed_len as usize].fill(0);
    std::fs::write(&dict_path, image).unwrap();
    let db = inspect(&dict_path);
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    for cursor in [false, true] {
        let (rows, metrics) = dict_scan(&db, None, std::slice::from_ref(&eq), cursor);
        assert_eq!(rows, needle_rows, "cleared-bitmap cursor={cursor}");
        assert_eq!(metrics.pruned_pages, 0, "cleared-bitmap cursor={cursor}");
    }

    // Filter bytes that no longer match their checksum, and resealed bytes in an unknown format,
    // both read as absent filters. Either kind of filter with all bits clear would otherwise
    // reject every literal.
    type Corrupt = fn(&mut [u8]);
    let corruptions: [(&str, Corrupt, bool); 2] = [
        ("cleared-blocks", |b| b[8..].fill(0), false),
        (
            "resealed-unknown-version",
            |b| {
                b[0] = 0xEE;
                b[8..].fill(0);
            },
            true,
        ),
    ];
    for (label, corrupt, reseal) in corruptions {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bloom_bytes.goose");
        bloom_table(&path);
        corrupt_bloom_bytes(&path, corrupt, reseal);
        check_bloom(&path, label);
    }
}

/// Eight stripes of 8,192 rows. Row `i` of stripe `s` holds `v = 8 * i + s` as `id` (Int64),
/// `k32` (Int32), `day` (Date32) and `note = n{v:07}` (Utf8), so every stripe's zone maps span
/// the same range and each value lives in exactly one stripe.
fn external_bloom_table(path: &Path) -> GooseWriteSummary {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k32", DataType::Int32, false),
        Field::new("day", DataType::Date32, false),
        Field::new("note", DataType::Utf8, false),
    ]);
    let options = GooseWriteOptions {
        stripe_rows: Some(8_192),
        ..GooseWriteOptions::default()
    };
    let mut writer = GooseFileWriter::create(path, &schema, options).unwrap();
    for s in 0..8i64 {
        let values: Vec<i64> = (0..8_192).map(|i| 8 * i + s).collect();
        let small = |make: fn(i32) -> ScalarValue| {
            values.iter().map(|&v| make(v as i32)).collect::<Vec<_>>()
        };
        let columns = [
            values.iter().copied().map(ScalarValue::Int64).collect(),
            small(ScalarValue::Int32),
            small(ScalarValue::Date32),
            values
                .iter()
                .map(|v| ScalarValue::Utf8(format!("n{v:07}")))
                .collect(),
        ];
        writer.write_batch(&batch(&schema, &columns)).unwrap();
    }
    writer.finish().unwrap()
}

#[test]
fn bloom_filters_live_in_the_data_area_after_their_stripe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external_bloom.goose");
    let summary = external_bloom_table(&path);
    let db = inspect(&path);
    let tv = db.view();
    assert_eq!(tv.num_stripes(), 8);
    let mut bloom_bytes = 0u64;
    for s in 0..tv.num_stripes() {
        let stripe =
            goose_format::test_utils::stripe_to_owned_meta(tv.stripe(s).unwrap(), &tv.ir_schema)
                .unwrap();
        // The stripe's filters are contiguous, in column order, right after its column chunks.
        let chunks_end = stripe
            .columns
            .iter()
            .flat_map(|c| {
                let p = &c.paged;
                [p.dict, p.fsst, p.zstd_dict, p.offsets, c.page_dict_mask]
                    .into_iter()
                    .flatten()
                    .map(|b| b.offset + u64::from(b.compressed_len))
                    .chain([p.data_offset + p.data_len])
            })
            .max()
            .unwrap();
        let mut next = chunks_end;
        for (c, col) in stripe.columns.iter().enumerate() {
            let span = col.bloom.unwrap_or_else(|| panic!("stripe {s} column {c}"));
            assert_eq!(span.offset, next, "stripe {s} column {c}");
            next += u64::from(span.compressed_len);
            bloom_bytes += u64::from(span.compressed_len);
            assert_eq!(
                col.storage_bytes(),
                col.paged.storage_bytes() + u64::from(span.compressed_len)
            );
        }
        assert!(next <= tv.trailer.footer_offset);
    }
    // The footer carries only the 32-byte spans.
    assert!(bloom_bytes > 250_000, "{bloom_bytes}");
    assert!(
        summary.footer_uncompressed_bytes * 20 < bloom_bytes,
        "{} footer bytes vs {bloom_bytes} Bloom bytes",
        summary.footer_uncompressed_bytes
    );
}

#[test]
fn only_equality_and_in_predicates_read_bloom_filters() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lazy_bloom.goose");
    external_bloom_table(&path);
    let db = inspect(&path);
    let tv = db.view();
    let column_bloom_bytes = |c: usize| -> u64 {
        (0..tv.num_stripes())
            .map(|s| {
                let span = tv
                    .stripe(s)
                    .unwrap()
                    .column(c)
                    .unwrap()
                    .bloom_span()
                    .unwrap();
                u64::from(span.compressed_len)
            })
            .sum()
    };

    // `COUNT(*)`, unfiltered and range-only scans plan without reading any filter.
    let lit = |v: ScalarValue| Expr::Literal(v);
    let range = goose_ir::binary(
        goose_ir::col("id"),
        goose_ir::BinaryOp::Lt,
        lit(ScalarValue::Int64(1_000)),
    );
    let not_eq = goose_ir::binary(
        goose_ir::col("k32"),
        goose_ir::BinaryOp::NotEq,
        lit(ScalarValue::Int32(3)),
    );
    for (projection, filters) in [
        (Some(&[][..]), vec![]),
        (None, vec![]),
        (None, vec![range]),
        (None, vec![not_eq]),
    ] {
        let src = db.open_table("b");
        let (_, stats) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                projection, &filters, 4096,
            ))
            .unwrap();
        assert_eq!(stats.pruned_files, 0, "{filters:?}");
        assert_eq!(src.scan_metrics().bytes_read, 0, "{filters:?}");
    }

    // Each probed literal lives in one stripe: the other seven are pruned after reading only
    // the probed column's filters.
    let v = 8 * 1_234 + 5;
    let in_list = |column: &str, values: Vec<ScalarValue>| Expr::InList {
        expr: Box::new(goose_ir::col(column)),
        list: values.into_iter().map(lit).collect(),
        negated: false,
    };
    let cases = [
        (goose_ir::col("id").eq(lit(ScalarValue::Int64(v))), 0, 7),
        (
            goose_ir::col("k32").eq(lit(ScalarValue::Int32(v as i32))),
            1,
            7,
        ),
        (
            goose_ir::col("day").eq(lit(ScalarValue::Date32(v as i32))),
            2,
            7,
        ),
        (
            goose_ir::col("note").eq(lit(ScalarValue::Utf8(format!("n{v:07}")))),
            3,
            7,
        ),
        (
            in_list(
                "k32",
                vec![ScalarValue::Int32(v as i32), ScalarValue::Int32(8 * 77 + 2)],
            ),
            1,
            6,
        ),
        (
            in_list(
                "day",
                vec![
                    ScalarValue::Date32(v as i32),
                    ScalarValue::Date32(8 * 77 + 2),
                ],
            ),
            2,
            6,
        ),
    ];
    for (filter, column, pruned) in cases {
        let src = db.open_table("b");
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), column);
        assert_eq!(stats.pruned_files, pruned, "{filter:?}");
        assert_eq!(rows.len(), 8 - pruned, "{filter:?}");
        let planned = src.scan_metrics().bytes_read;
        assert!(planned >= column_bloom_bytes(column), "{filter:?}");
        // Planning reads filters; the surviving stripes add their column data.
        let src = db.open_table("b");
        src.plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            std::slice::from_ref(&filter),
            4096,
        ))
        .unwrap();
        assert_eq!(
            src.scan_metrics().bytes_read,
            column_bloom_bytes(column),
            "{filter:?}"
        );
    }

    // An equality on a value outside every zone map reads no filter.
    let src = db.open_table("b");
    let (_, stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[goose_ir::col("id").eq(lit(ScalarValue::Int64(-5)))],
            4096,
        ))
        .unwrap();
    assert_eq!(stats.pruned_files, 8);
    assert_eq!(src.scan_metrics().bytes_read, 0);
}

#[test]
fn page_dict_masks_live_in_the_data_area_after_their_stripe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external_page_dict.goose");
    page_dict_table(&path);
    let db = inspect(&path);
    let tv = db.view();
    let stripe =
        goose_format::test_utils::stripe_to_owned_meta(tv.stripe(0).unwrap(), &tv.ir_schema)
            .unwrap();
    let (cat, v) = (&stripe.columns[0], &stripe.columns[1]);
    let span = cat.page_dict_mask.expect("bitmap span");
    assert!(v.page_dict_mask.is_none());

    // The bitmap immediately follows the column's in-stripe data + dictionary (contiguous for
    // filtered metadata reads, yet outside the unfiltered whole-column window), while `PGI1`
    // lives in the contiguous trailing page-index region right before the footer.
    let in_stripe_len = check_coalesce_whole_col(&cat.paged).expect("in-stripe coalesced window");
    assert_eq!(
        in_stripe_len as u64,
        cat.paged.storage_bytes() - u64::from(cat.paged.page_index.compressed_len)
    );
    assert_eq!(span.offset, cat.paged.data_offset + in_stripe_len as u64);
    assert!(span.offset + u64::from(span.compressed_len) <= v.paged.data_offset);
    assert!(span.offset + u64::from(span.compressed_len) <= tv.trailer.footer_offset);
    let (pgi_start, pgi_end) = tv.page_index_region().expect("trailing PGI1 region");
    assert_eq!(pgi_end, tv.trailer.footer_offset);
    assert!(cat.paged.page_index.offset >= pgi_start);
    assert_eq!(
        cat.storage_bytes(),
        cat.paged.storage_bytes() + u64::from(span.compressed_len)
    );
    let image = std::fs::read(&path).unwrap();
    let bitmap = &image[span.offset as usize..][..span.compressed_len as usize];
    span.verify(bitmap).unwrap();

    // The footer carries the span but none of the bitmap bytes.
    let footer_bytes = &image[tv.trailer.footer_offset as usize..image.len() - FILE_TRAILER_BYTES];
    assert!(!footer_bytes.windows(bitmap.len()).any(|w| w == bitmap));
}

#[test]
fn only_null_rejecting_dictionary_filters_read_page_dict_masks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lazy_page_dict.goose");
    let (_, cats) = page_dict_table(&path);
    // The same data without bitmap spans: a scan that never reads the bitmap reads the same
    // bytes from both files.
    let bare = dir.path().join("bare_page_dict.goose");
    std::fs::copy(&path, &bare).unwrap();
    rewrite_chunk_metas(&bare, |c| c.page_dict_mask = None);
    let (db, bare_db) = (inspect(&path), inspect(&bare));
    assert!(
        db.view()
            .stripe(0)
            .unwrap()
            .column(0)
            .unwrap()
            .page_dict_mask_span()
            .is_some()
    );

    let [is_null, not_distinct_null, distinct, or_null] = null_selecting_dictionary_filters();
    let v_range = goose_ir::binary(
        goose_ir::col("v"),
        goose_ir::BinaryOp::Lt,
        Expr::Literal(ScalarValue::Int64(10_000)),
    );
    // `COUNT(*)`, unfiltered scans, NULL-selecting predicates and filters on columns without a
    // dictionary never read the bitmap.
    let cases: [(Option<&[usize]>, Vec<Expr>); 7] = [
        (Some(&[][..]), vec![]),
        (None, vec![]),
        (None, vec![is_null]),
        (None, vec![not_distinct_null]),
        (None, vec![distinct]),
        (None, vec![or_null]),
        (None, vec![v_range]),
    ];
    for (projection, filters) in &cases {
        for cursor in [false, true] {
            let (rows, metrics) = dict_scan(&db, *projection, filters, cursor);
            let (bare_rows, bare_metrics) = dict_scan(&bare_db, *projection, filters, cursor);
            let label = format!("{filters:?} cursor={cursor}");
            assert_eq!(rows, bare_rows, "{label}");
            assert_eq!(metrics.bytes_read, bare_metrics.bytes_read, "{label}");
            assert_eq!(metrics.pruned_pages, bare_metrics.pruned_pages, "{label}");
        }
    }
    // `COUNT(*)` reads no column data at all.
    assert_eq!(dict_scan(&db, Some(&[][..]), &[], false).1.bytes_read, 0);

    // A NULL-rejecting equality or `IN` on the dictionary column loads the bitmap with the
    // column's metadata and skips the seven pages without a selected code.
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    let not_distinct = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        utf8_lit("c07x"),
    );
    let in_list = Expr::InList {
        expr: Box::new(goose_ir::col("cat")),
        list: vec![utf8_lit("c07x"), utf8_lit("c99")],
        negated: false,
    };
    for filter in [eq, not_distinct, in_list] {
        for cursor in [false, true] {
            let label = format!("{filter:?} cursor={cursor}");
            let filters = std::slice::from_ref(&filter);
            let (rows, metrics) = dict_scan(&db, None, filters, cursor);
            assert_eq!(rows, needle_rows, "{label}");
            assert_eq!(
                (metrics.total_pages, metrics.pruned_pages),
                (8, 7),
                "{label}"
            );
            let (bare_rows, bare_metrics) = dict_scan(&bare_db, None, filters, cursor);
            assert_eq!(bare_rows, needle_rows, "{label}");
            assert_eq!(bare_metrics.pruned_pages, 0, "{label}");
        }
    }
}

#[test]
fn dataset_commit_preserves_page_dict_masks_across_parts() {
    let dir = tempfile::tempdir().unwrap();
    let dataset = dir.path().join("parts");
    let (schema, data, cats) = page_dict_batch();
    let mut config = SinkConfig::new(&dataset);
    config.format = SinkFormat::Goose;
    config.write_mode = SinkWriteMode::Overwrite;
    config.goose_options = Some(GooseWriteOptions::default());
    let staging = staging_dir_for(&dataset, &new_run_id());
    let mut outcomes = Vec::new();
    for worker in 0..2 {
        let mut writer =
            DriverSinkWriter::new(config.clone(), schema.clone(), &staging, worker, 0).unwrap();
        writer.write_batch(&data).unwrap();
        outcomes.push(writer.finish().unwrap());
    }
    let summary = commit_sink(&config, &schema, outcomes).unwrap();
    assert_eq!(summary.rows_written, 2 * cats.len() as u64);
    assert_eq!(summary.files_written, 2);

    // Every committed `part-*.goose` file keeps a valid bitmap right after its page index.
    let mut part_paths: Vec<String> = std::fs::read_dir(&dataset)
        .unwrap()
        .map(|e| e.unwrap().path().to_string_lossy().into_owned())
        .filter(|p| p.ends_with(".goose"))
        .collect();
    part_paths.sort();
    assert_eq!(part_paths.len(), 2);
    for p in &part_paths {
        let part_path = Path::new(p);
        let file = inspect(part_path);
        let image = std::fs::read(part_path).unwrap();
        let tv = file.view();
        assert_eq!(tv.num_stripes(), 1);
        let stripe =
            goose_format::test_utils::stripe_to_owned_meta(tv.stripe(0).unwrap(), &tv.ir_schema)
                .unwrap();
        let span = stripe.columns[0].page_dict_mask.expect("bitmap span");
        assert!(stripe.columns[1].page_dict_mask.is_none());
        let in_stripe_len = check_coalesce_whole_col(&stripe.columns[0].paged).unwrap() as u64;
        assert_eq!(
            span.offset,
            stripe.columns[0].paged.data_offset + in_stripe_len
        );
        let (pgi_start, pgi_end) = tv.page_index_region().expect("trailing PGI1 region");
        assert_eq!(pgi_end, tv.trailer.footer_offset);
        assert!(stripe.columns[0].paged.page_index.offset >= pgi_start);
        span.verify(&image[span.offset as usize..][..span.compressed_len as usize])
            .unwrap();
    }

    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    for cursor in [false, true] {
        let src = GooseTableSource::open_locations(
            "t",
            part_paths.clone(),
            StorageCredentials::default(),
        )
        .unwrap();
        let (rows, metrics) = dict_scan_source(&src, None, std::slice::from_ref(&eq), cursor);
        assert_eq!(rows, 2 * needle_rows, "cursor={cursor}");
        assert!(metrics.pruned_pages > 0, "cursor={cursor}");
    }
}
