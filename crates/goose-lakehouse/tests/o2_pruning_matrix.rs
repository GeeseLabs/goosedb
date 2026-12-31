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

//! Pruning matrix for file and table scans. Each case states which layer may
//! skip work (Parquet Bloom filters, page indexes, Iceberg manifests and data
//! files) and checks that the skipped scan returns the rows of a scan that
//! cannot skip anything.

use std::collections::HashMap;
use std::ops::Range;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use arrow_array::ArrayRef;
use arrow_array::Float64Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_schema::DataType as ArrowType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use arrow_schema::TimeUnit;
use goose_io::BoxFuture;
use goose_io::ByteRange;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_io::ScanPlanStats;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::is_not_null;
use goose_ir::is_null;
use goose_ir::lit;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::IcebergCommitMode;
use goose_lakehouse::iceberg::writer::IcebergStagedFile;
use goose_vector::RowVector;
use goose_vector::Vector;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

/// Row groups in each Bloom fixture. Every group spans the whole key domain.
const GROUPS: i64 = 4;
/// Rows per Bloom fixture group.
const GROUP_ROWS: i64 = 4096;
/// Key stride. Group `g` stores `id = STRIDE * i + g`, so residues `GROUPS..STRIDE`
/// fall inside every group's bounds without occurring anywhere.
const STRIDE: i64 = 8;

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("o2-{label}-{}", goose_io::new_run_id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn key_of(id: i64) -> String {
    format!("key-{id:08}")
}

/// Chunk statistics without dictionaries or a page index: the reference file
/// can skip a group through its zone map alone, isolating the Bloom filter.
fn bloom_props(enabled: bool) -> WriterProperties {
    WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_dictionary_enabled(false)
        .set_offset_index_disabled(true)
        .set_bloom_filter_fpp(0.001)
        .set_bloom_filter_max_ndv(GROUP_ROWS as u64)
        // Last: the two setters above enable Bloom filters implicitly.
        .set_bloom_filter_enabled(enabled)
        .build()
}

/// Writes the interleaved Bloom fixture: `id`, `name`, `price`, nullable `tag`
/// and a timestamp `ts`, one flushed row group per residue.
fn write_interleaved(path: &Path, props: WriterProperties) {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowType::Int64, false),
        ArrowField::new("name", ArrowType::Utf8, false),
        ArrowField::new("price", ArrowType::Float64, false),
        ArrowField::new("tag", ArrowType::Utf8, true),
        ArrowField::new(
            "ts",
            ArrowType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).unwrap();
    for group in 0..GROUPS {
        let ids: Vec<i64> = (0..GROUP_ROWS).map(|i| STRIDE * i + group).collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from_iter_values(
                ids.iter().map(|&id| key_of(id)),
            )),
            Arc::new(Float64Array::from_iter_values(
                ids.iter().map(|&id| id as f64 + 0.25),
            )),
            Arc::new(StringArray::from_iter(
                ids.iter()
                    .map(|&id| (id % 97 != 0).then(|| format!("t{}", id % 13))),
            )),
            Arc::new(TimestampMicrosecondArray::from(ids.clone())),
        ];
        writer
            .write(&RecordBatch::try_new(schema.clone(), columns).unwrap())
            .unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
}

fn in_list(column: &str, values: Vec<Expr>, negated: bool) -> Expr {
    Expr::InList {
        expr: Box::new(col(column)),
        list: values,
        negated,
    }
}

struct Scan {
    ids: Vec<i64>,
    stats: ScanPlanStats,
    planned_bytes: u64,
    planned_rows: usize,
}

/// Plans and reads `id` (column 0) under `filters`, returning sorted ids.
fn scan(table: &dyn TableSource, filters: &[Expr], morsel_rows: usize) -> Scan {
    let (morsels, stats) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            filters,
            morsel_rows,
        ))
        .unwrap();
    let planned_bytes = morsels
        .iter()
        .map(|m| m.planned_scan_bytes().unwrap_or(0))
        .sum();
    let planned_rows = morsels.iter().map(|m| m.estimated_rows()).sum();
    let mut ids = Vec::new();
    for morsel in &morsels {
        for batch in table.read_morsel(morsel, 1024).unwrap() {
            let batch = batch.compact();
            for row in 0..batch.num_rows {
                match &batch.get_row(row)[0] {
                    ScalarValue::Int64(id) => ids.push(*id),
                    other => panic!("unexpected id {other:?}"),
                }
            }
        }
    }
    ids.sort_unstable();
    Scan {
        ids,
        stats,
        planned_bytes,
        planned_rows,
    }
}

fn parquet_metadata(path: &Path) -> ParquetMetaData {
    SerializedFileReader::new(std::fs::File::open(path).unwrap())
        .unwrap()
        .metadata()
        .clone()
}

/// Byte range of the Bloom filter of `column` in `group`.
fn bloom_range(meta: &ParquetMetaData, group: usize, column: usize) -> Range<u64> {
    let chunk = meta.row_group(group).column(column);
    let start = chunk.bloom_filter_offset().unwrap() as u64;
    start..start + chunk.bloom_filter_length().unwrap() as u64
}

struct BloomFixture {
    _dir: TestDir,
    path: PathBuf,
    bloom: ParquetTableSource,
    plain: ParquetTableSource,
}

impl BloomFixture {
    fn new(label: &str) -> Self {
        let dir = TestDir::new(label);
        let path = dir.join("bloom.parquet");
        let plain_path = dir.join("plain.parquet");
        write_interleaved(&path, bloom_props(true));
        write_interleaved(&plain_path, bloom_props(false));
        for (file, enabled) in [(&path, true), (&plain_path, false)] {
            let meta = parquet_metadata(file);
            let chunk = meta.row_group(0).column(0);
            assert_eq!(chunk.bloom_filter_offset().is_some(), enabled);
        }
        let bloom = ParquetTableSource::open("bloom", vec![path.clone()]).unwrap();
        let plain = ParquetTableSource::open("plain", vec![plain_path]).unwrap();
        Self {
            _dir: dir,
            path,
            bloom,
            plain,
        }
    }

    /// Scans both files and checks that the Bloom file returns exactly the rows
    /// of the file without filters. Returns the Bloom scan.
    fn check(&self, filters: &[Expr]) -> Scan {
        let with_bloom = scan(&self.bloom, filters, GROUP_ROWS as usize);
        let reference = scan(&self.plain, filters, GROUP_ROWS as usize);
        assert_eq!(with_bloom.ids, reference.ids, "{filters:?}");
        assert_eq!(reference.stats.total_row_groups, GROUPS as usize);
        assert_eq!(with_bloom.stats.total_row_groups, GROUPS as usize);
        assert!(
            with_bloom.stats.pruned_row_groups >= reference.stats.pruned_row_groups,
            "{filters:?}"
        );
        with_bloom
    }
}

#[test]
fn bloom_prunes_point_lookups_inside_zone_map_bounds() {
    let fixture = BloomFixture::new("point");
    let everything = scan(&fixture.plain, &[], GROUP_ROWS as usize);
    assert_eq!(everything.ids.len(), (GROUPS * GROUP_ROWS) as usize);

    // Every group's bounds contain each needle, so only the filters can skip.
    let present = STRIDE * 1234 + 2;
    let absent = STRIDE * 1234 + 5;
    for (filter, expected) in [
        (col("id").eq(lit(present)), vec![present]),
        (col("id").eq(lit(absent)), vec![]),
        (col("name").eq(lit(key_of(present).as_str())), vec![present]),
        (col("name").eq(lit(key_of(absent).as_str())), vec![]),
        (col("price").eq(lit(present as f64 + 0.25)), vec![present]),
        (col("price").eq(lit(absent as f64 + 0.25)), vec![]),
    ] {
        let plain = scan(&fixture.plain, std::slice::from_ref(&filter), 4096);
        assert_eq!(plain.stats.pruned_row_groups, 0, "{filter:?}");
        let bloom = fixture.check(std::slice::from_ref(&filter));
        assert_eq!(bloom.ids, expected, "{filter:?}");
        let survivors = expected.len();
        assert_eq!(
            bloom.stats.pruned_row_groups,
            GROUPS as usize - survivors,
            "{filter:?}"
        );
        // Bloom pruning happens before any data page is planned.
        assert!(bloom.stats.bytes_scanned < plain.stats.bytes_scanned);
        assert!(bloom.planned_bytes < plain.planned_bytes);
        assert_eq!(bloom.planned_rows, survivors * GROUP_ROWS as usize);
    }
}

#[test]
fn bloom_prunes_in_lists_only_when_every_value_misses() {
    let fixture = BloomFixture::new("in-list");
    let absent = |i: i64| STRIDE * i + 6;
    let in_group = |i: i64, group: i64| STRIDE * i + group;

    let all_miss = in_list("id", vec![lit(absent(1)), lit(absent(900))], false);
    let scan = fixture.check(&[all_miss]);
    assert!(scan.ids.is_empty());
    assert_eq!(scan.stats.pruned_row_groups, GROUPS as usize);

    let partial = in_list(
        "id",
        vec![lit(absent(7)), lit(in_group(42, 1)), lit(in_group(3000, 3))],
        false,
    );
    let scan = fixture.check(&[partial]);
    assert_eq!(scan.ids, vec![in_group(42, 1), in_group(3000, 3)]);
    assert_eq!(scan.stats.pruned_row_groups, 2);

    let names = in_list(
        "name",
        vec![
            lit(key_of(absent(5)).as_str()),
            lit(key_of(in_group(5, 2)).as_str()),
        ],
        false,
    );
    let scan = fixture.check(&[names]);
    assert_eq!(scan.ids, vec![in_group(5, 2)]);
    assert_eq!(scan.stats.pruned_row_groups, 3);
}

#[test]
fn bloom_never_drops_rows_for_null_negated_or_unsupported_predicates() {
    let fixture = BloomFixture::new("fail-open");
    let present = STRIDE * 77 + 3;
    let absent = STRIDE * 77 + 4;

    // A NULL literal never matches, so the rows come from the reference scan.
    fixture.check(&[col("id").eq(lit(ScalarValue::Null(DataType::Int64)))]);
    let with_null = in_list(
        "id",
        vec![lit(ScalarValue::Null(DataType::Int64)), lit(present)],
        false,
    );
    // The scan leaves a list holding NULL to the executor, so it may return a
    // superset; it must still contain the match.
    assert!(fixture.check(&[with_null]).ids.contains(&present));

    // Bloom filters hash only non-null values.
    let nulls = fixture.check(&[is_null(col("tag"))]);
    let expected: Vec<i64> = (0..STRIDE * GROUP_ROWS)
        .filter(|id| id % 97 == 0 && id % STRIDE < GROUPS)
        .collect();
    assert_eq!(nulls.ids, expected);
    assert_eq!(nulls.stats.pruned_row_groups, 0);
    fixture.check(&[is_not_null(col("tag")), col("tag").eq(lit("t5"))]);

    // Negation is satisfied by every value absent from the filter.
    // The scan may leave these to the executor; every other row must remain.
    let others = |ids: &[i64]| ids.iter().filter(|&&id| id != present).count();
    let negated = fixture.check(&[in_list("id", vec![lit(present), lit(absent)], true)]);
    assert_eq!(others(&negated.ids), (GROUPS * GROUP_ROWS - 1) as usize);
    assert_eq!(negated.stats.pruned_row_groups, 0);
    let not_equal = fixture.check(&[col("id").neq(lit(present))]);
    assert_eq!(others(&not_equal.ids), (GROUPS * GROUP_ROWS - 1) as usize);

    // Timestamps carry a logical annotation the filter does not decode.
    let ts = |v| col("ts").eq(lit(ScalarValue::TimestampMicros(v)));
    assert_eq!(fixture.check(&[ts(present)]).ids, vec![present]);
    assert!(fixture.check(&[ts(absent)]).ids.is_empty());
}

#[test]
fn bloom_float_probes_cover_both_zeros_and_skip_nan() {
    let dir = TestDir::new("float");
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowType::Int64, false),
        ArrowField::new("z", ArrowType::Float64, false),
    ]));
    let mut tables = Vec::new();
    for enabled in [true, false] {
        let path = dir.join(&format!("float-{enabled}.parquet"));
        let props = bloom_props(enabled);
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        for values in [[-1.0, 0.0, f64::NAN, 1.0], [-2.0, -0.0, 0.5, 2.0]] {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
                    Arc::new(Float64Array::from(values.to_vec())),
                ],
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
        tables.push(ParquetTableSource::open("t", vec![path]).unwrap());
    }
    for value in [0.0, -0.0, f64::NAN, 0.5, 1.5] {
        let filter = [col("z").eq(lit(value))];
        let bloom = scan(&tables[0], &filter, 16);
        let plain = scan(&tables[1], &filter, 16);
        assert_eq!(bloom.ids, plain.ids, "{value}");
        if value == 0.0 {
            // Each group stores one zero; neither sign may prune it.
            assert_eq!(bloom.stats.pruned_row_groups, plain.stats.pruned_row_groups);
        }
    }
    let half = scan(&tables[0], &[col("z").eq(lit(0.5))], 16);
    assert_eq!(half.ids, vec![2]);
    assert_eq!(half.stats.pruned_row_groups, 1);
}

#[test]
fn bloom_keeps_groups_whose_filter_header_is_corrupt() {
    let fixture = BloomFixture::new("corrupt");
    let meta = parquet_metadata(&fixture.path);
    let mut bytes = std::fs::read(&fixture.path).unwrap();
    // Group 0's filter header becomes an invalid Thrift field.
    let header = bloom_range(&meta, 0, 0);
    bytes[header.start as usize..header.start as usize + 8].fill(0xFF);
    let corrupt = fixture.path.with_file_name("corrupt.parquet");
    std::fs::write(&corrupt, &bytes).unwrap();
    let table = ParquetTableSource::open("corrupt", vec![corrupt]).unwrap();

    let absent = STRIDE * 500 + 7;
    let missing = scan(&table, &[col("id").eq(lit(absent))], 4096);
    assert!(missing.ids.is_empty());
    assert_eq!(missing.stats.pruned_row_groups, GROUPS as usize - 1);
    let present = STRIDE * 500;
    let found = scan(&table, &[col("id").eq(lit(present))], 4096);
    assert_eq!(found.ids, vec![present]);
    assert_eq!(found.stats.pruned_row_groups, GROUPS as usize - 1);
}

/// In-memory store that records every metadata probe and range read.
#[derive(Default)]
struct CountingStore {
    objects: HashMap<String, bytes::Bytes>,
    /// Reads starting inside one of these ranges fail.
    failing: Vec<Range<u64>>,
    heads: Mutex<Vec<String>>,
    gets: Mutex<Vec<(String, Range<u64>)>>,
}

fn normalize(key: &str) -> &str {
    key.strip_prefix("file://").unwrap_or(key)
}

fn overlaps(a: &Range<u64>, b: &Range<u64>) -> bool {
    a.start < b.end && b.start < a.end
}

impl CountingStore {
    fn insert_tree(&mut self, root: &Path) {
        for entry in std::fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                self.insert_tree(&path);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                self.objects
                    .insert(path.to_str().unwrap().to_owned(), bytes.into());
            }
        }
    }

    fn clear(&self) {
        self.heads.lock().unwrap().clear();
        self.gets.lock().unwrap().clear();
    }

    fn heads_matching(&self, f: impl Fn(&str) -> bool) -> usize {
        self.heads.lock().unwrap().iter().filter(|k| f(k)).count()
    }

    fn gets_matching(&self, f: impl Fn(&str, &Range<u64>) -> bool) -> usize {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, r)| f(k, r))
            .count()
    }
}

impl ObjectStore for CountingStore {
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move {
            let key = normalize(key);
            self.heads.lock().unwrap().push(key.to_owned());
            self.objects
                .get(key)
                .map(|bytes| bytes.len() as u64)
                .ok_or_else(|| exn::Exn::new(IoError::table_not_found(format!("{key} missing"))))
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<bytes::Bytes, IoError>> {
        Box::pin(async move {
            let key = normalize(key);
            let range = start..start + len as u64;
            self.gets
                .lock()
                .unwrap()
                .push((key.to_owned(), range.clone()));
            if self.failing.iter().any(|f| f.contains(&start)) {
                exn::bail!(IoError::transport("injected read failure"));
            }
            let bytes = self
                .objects
                .get(key)
                .ok_or_else(|| IoError::table_not_found(format!("{key} missing")))?;
            let end = ByteRange::new(start, len)
                .end()
                .filter(|end| *end <= bytes.len() as u64)
                .ok_or_else(|| IoError::transport("Invalid range"))?;
            Ok(bytes.slice(start as usize..end as usize))
        })
    }
}

/// Writes one `id` column whose groups hold disjoint even ranges, so zone maps
/// prune every group but the one whose bounds contain an odd needle.
fn write_disjoint(path: &Path) -> Vec<Range<i64>> {
    const ROWS: i64 = 8192;
    const SPAN: i64 = 100_000;
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "id",
        ArrowType::Int64,
        false,
    )]));
    let props = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_fpp(0.001)
        .set_bloom_filter_max_ndv(ROWS as u64)
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        schema.clone(),
        Some(props),
    )
    .unwrap();
    let mut bounds = Vec::new();
    for group in 0..GROUPS {
        let ids: Vec<i64> = (0..ROWS).map(|i| group * SPAN + 2 * i).collect();
        bounds.push(ids[0]..ids[ids.len() - 1] + 1);
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))]).unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    bounds
}

#[test]
fn remote_bloom_reads_only_groups_that_survive_zone_maps() {
    let dir = TestDir::new("remote-bloom");
    let path = dir.join("remote.parquet");
    let bounds = write_disjoint(&path);
    let meta = parquet_metadata(&path);
    let blooms: Vec<_> = (0..GROUPS as usize)
        .map(|group| bloom_range(&meta, group, 0))
        .collect();
    let file_len = std::fs::metadata(&path).unwrap().len();
    // The footer's opening tail read may hold the last groups' filters; group 1
    // lies well before it, so its probe is a separate GET.
    assert!(blooms[1].end + 64 * 1024 < file_len);
    let key = path.to_str().unwrap().to_owned();

    let open = |failing: Vec<Range<u64>>| {
        let mut store = CountingStore {
            failing,
            ..Default::default()
        };
        store.insert_tree(&dir.0);
        let store = Arc::new(store);
        let table = ParquetTableSource::open_with_object_store(
            "remote",
            vec![path.clone()],
            store.clone(),
            ObjectStoreScanOptions::default(),
        )
        .unwrap();
        // Load and cache the footer, then measure planning alone.
        scan(&table, &[], 8192);
        store.clear();
        (store, table)
    };

    let (store, table) = open(Vec::new());
    let absent = bounds[1].start + 1;
    let pruned = scan(&table, &[col("id").eq(lit(absent))], 8192);
    assert!(pruned.ids.is_empty());
    assert_eq!(pruned.stats.pruned_row_groups, GROUPS as usize);
    let probes = |group: usize| store.gets_matching(|k, r| k == key && overlaps(r, &blooms[group]));
    assert_eq!(probes(1), 1);
    for group in [0, 2, 3] {
        assert_eq!(
            probes(group),
            0,
            "zone-pruned group {group} read its filter"
        );
    }
    // No data page of any group was fetched.
    assert_eq!(store.gets_matching(|_, r| !overlaps(r, &blooms[1])), 0);
    assert_eq!(store.heads_matching(|_| true), 0);

    store.clear();
    let present = bounds[1].start + 2;
    let found = scan(&table, &[col("id").eq(lit(present))], 8192);
    assert_eq!(found.ids, vec![present]);
    assert_eq!(found.stats.pruned_row_groups, GROUPS as usize - 1);
    for group in [0, 2, 3] {
        assert_eq!(probes(group), 0);
    }

    // A failed filter read keeps the group and the query still succeeds.
    let (store, table) = open(vec![blooms[1].clone()]);
    let kept = scan(&table, &[col("id").eq(lit(absent))], 8192);
    assert!(kept.ids.is_empty());
    assert_eq!(kept.stats.pruned_row_groups, GROUPS as usize - 1);
    assert!(store.gets_matching(|_, r| overlaps(r, &blooms[1])) > 0);
    let found = scan(&table, &[col("id").eq(lit(present))], 8192);
    assert_eq!(found.ids, vec![present]);
}

#[test]
fn page_index_skips_pages_inside_an_overlapping_row_group() {
    const PAGE_ROWS: usize = 256;
    const ROWS: i64 = 16 * PAGE_ROWS as i64;
    let dir = TestDir::new("pages");
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowType::Int64, false),
        ArrowField::new("payload", ArrowType::Utf8, false),
    ]));
    let mut tables = Vec::new();
    for statistics in [EnabledStatistics::Page, EnabledStatistics::Chunk] {
        let path = dir.join(&format!("pages-{statistics:?}.parquet"));
        let props = WriterProperties::builder()
            .set_statistics_enabled(statistics)
            .set_offset_index_disabled(statistics != EnabledStatistics::Page)
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(PAGE_ROWS)
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        // Even ids in one sorted group; the group's bounds hold every needle.
        let ids: Vec<i64> = (0..ROWS).map(|i| 2 * i).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from_iter_values(
                    ids.iter().map(|id| format!("payload-{id:016}")),
                )),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let meta = parquet_metadata(&path);
        assert_eq!(meta.num_row_groups(), 1);
        if statistics == EnabledStatistics::Page {
            let chunk = meta.row_group(0).column(0);
            assert!(chunk.column_index_offset().is_some() && chunk.offset_index_offset().is_some());
        }
        tables.push(ParquetTableSource::open("t", vec![path]).unwrap());
    }

    let needle = 2 * (5 * PAGE_ROWS as i64 + 17);
    for filters in [
        vec![col("id").eq(lit(needle))],
        vec![col("id").gte(lit(needle)), col("id").lt(lit(needle + 20))],
        vec![col("id").eq(lit(needle + 1))],
    ] {
        let paged = scan(&tables[0], &filters, PAGE_ROWS);
        let whole = scan(&tables[1], &filters, PAGE_ROWS);
        assert_eq!(paged.ids, whole.ids, "{filters:?}");
        assert_eq!(whole.stats.pruned_row_groups, 0);
        assert_eq!(whole.planned_rows, ROWS as usize);
        // The index admits at most the single page holding the needle's bounds.
        assert!(paged.planned_rows <= PAGE_ROWS, "{filters:?}");
    }
    let found = scan(&tables[0], &[col("id").eq(lit(needle))], PAGE_ROWS);
    assert_eq!(found.ids, vec![needle]);
    assert_eq!(found.planned_rows, PAGE_ROWS);
}

fn region_batch(schema: &Schema, region: &str, ids: Range<i64>) -> RowVector {
    let regions: Vec<_> = ids
        .clone()
        .map(|_| ScalarValue::Utf8(region.into()))
        .collect();
    let ids: Vec<_> = ids.map(ScalarValue::Int64).collect();
    RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Utf8, &regions).unwrap(),
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
        ],
    )
    .unwrap()
}

#[test]
fn iceberg_prunes_manifests_and_files_without_probing_known_sizes() {
    let dir = TestDir::new("iceberg");
    let table_dir = dir.join("table");
    std::fs::create_dir_all(&table_dir).unwrap();
    let staging = dir.join("staging");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = Schema::new(vec![
        Field::new("region", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
    ]);
    // One commit per region gives each region its own manifest.
    let regions = [
        ("east", 0..1000),
        ("west", 1000..2000),
        ("north", 2000..3000),
    ];
    for (n, (region, ids)) in regions.iter().enumerate() {
        let staged_path = staging.join(format!("{region}.parquet"));
        let batch = region_batch(&schema, region, ids.clone());
        goose_io::write_parquet_file(&staged_path, &schema, &[batch], 256).unwrap();
        let file = IcebergStagedFile {
            bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
            staged_path,
            relative_name: format!("{region}.parquet"),
            partition_values: [(
                "region".to_owned(),
                Some(ScalarValue::Utf8((*region).into())),
            )]
            .into(),
            rows_written: (ids.end - ids.start) as u64,
            remote_uri: None,
            precomputed_stats: None,
        };
        let mode = if n == 0 {
            IcebergCommitMode::Overwrite
        } else {
            IcebergCommitMode::Append
        };
        IcebergTableWriter::commit_parquet_files(
            &table_dir,
            &schema,
            &["region".to_owned()],
            &[file],
            mode,
            2,
        )
        .unwrap();
    }

    let mut store = CountingStore::default();
    store.insert_tree(&table_dir);
    let data_key = |region: &str| {
        store
            .objects
            .keys()
            .find(|k| k.ends_with(&format!("/{region}.parquet")))
            .unwrap()
            .clone()
    };
    // Data and manifest of a commit share its `snap-<snapshot>-<commit>` token.
    let manifest_key = |region: &str| {
        let data = data_key(region);
        let token = Path::new(&data)
            .parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        store
            .objects
            .keys()
            .find(|k| k.ends_with(&format!("{token}-manifest.avro")))
            .unwrap()
            .clone()
    };
    let (east, west, north) = (data_key("east"), data_key("west"), data_key("north"));
    let skipped_manifests = [manifest_key("west"), manifest_key("north")];
    let east_manifest = manifest_key("east");
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let metadata = table_dir.join(format!("metadata/v{}.metadata.json", hint.trim()));
    let store = Arc::new(store);
    let table = IcebergTableSource::open_with_store(
        "t",
        metadata.to_str().unwrap(),
        None,
        store.clone(),
        Default::default(),
    )
    .unwrap();
    store.clear();

    let read_ids = |filters: &[Expr]| {
        let (morsels, stats) = table
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[1]),
                filters,
                1024,
            ))
            .unwrap();
        let mut ids = Vec::new();
        for morsel in &morsels {
            for batch in table.read_morsel(morsel, 1024).unwrap() {
                let batch = batch.compact();
                for row in 0..batch.num_rows {
                    if let ScalarValue::Int64(id) = batch.get_row(row)[0] {
                        ids.push(id);
                    }
                }
            }
        }
        ids.sort_unstable();
        (ids, stats)
    };

    let (ids, stats) = read_ids(&[col("region").eq(lit("east")), col("id").eq(lit(5_i64))]);
    assert_eq!(ids, vec![5]);
    assert_eq!(stats.total_files, 3);
    assert_eq!(stats.pruned_files, 2);
    for key in skipped_manifests.iter().chain([&west, &north]) {
        assert_eq!(store.gets_matching(|k, _| k == key), 0, "{key} was read");
    }
    assert!(store.gets_matching(|k, _| k == east_manifest) > 0);
    assert!(store.gets_matching(|k, _| k == east) > 0);
    // Manifests record each data file's size, so no data file is probed.
    assert_eq!(store.heads_matching(|k| k.ends_with(".parquet")), 0);

    // Column bounds in the manifest prune files of a surviving manifest set.
    store.clear();
    let (ids, stats) = read_ids(&[col("id").eq(lit(2500_i64))]);
    assert_eq!(ids, vec![2500]);
    assert_eq!(stats.pruned_files, 2);
    assert_eq!(store.gets_matching(|k, _| k == east || k == west), 0);
    assert_eq!(store.heads_matching(|k| k.ends_with(".parquet")), 0);

    // Without filters every file is read, still without size probes.
    store.clear();
    let (ids, stats) = read_ids(&[]);
    assert_eq!(ids, (0..3000).collect::<Vec<_>>());
    assert_eq!(stats.pruned_files, 0);
    assert_eq!(store.heads_matching(|k| k.ends_with(".parquet")), 0);
}
