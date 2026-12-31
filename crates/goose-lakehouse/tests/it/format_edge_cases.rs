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

//! Adversarial edge cases for the Parquet, CSV/TSV/JSON and Iceberg read and write paths.
//! Every malformed input must fail with an error rather than a panic, and every valid
//! input must decode to the exact values that were written.

mod parquet_files {
    //! Parquet reader and writer: physical and logical types, nested data, schema
    //! evolution across files, statistics pruning and malformed footers and pages.

    use std::fs;
    use std::fs::File;
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::Arc;

    use goose_io::IoError;
    use goose_io::ParquetTableSource;
    use goose_io::TableSource;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    use parquet::basic::Compression;
    use parquet::basic::Encoding;
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::data_type::FixedLenByteArray;
    use parquet::data_type::Int96;
    use parquet::file::metadata::ColumnChunkMetaDataBuilder;
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::metadata::ParquetMetaDataWriter;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::statistics::Statistics;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    use crate::common::TestDir;

    struct Scratch(TestDir);

    impl Scratch {
        fn new(label: &str) -> Self {
            Self(TestDir::new(&format!("parquet-edge-{label}")))
        }

        fn file(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }

    enum Values {
        Bool(Vec<bool>),
        I32(Vec<i32>),
        I64(Vec<i64>),
        I96(Vec<Int96>),
        F32(Vec<f32>),
        F64(Vec<f64>),
        Bytes(Vec<ByteArray>),
        Fixed(Vec<FixedLenByteArray>),
    }

    /// One leaf column chunk: dense values plus optional definition and repetition levels.
    struct Leaf {
        values: Values,
        defs: Option<Vec<i16>>,
        reps: Option<Vec<i16>>,
    }

    fn leaf(values: Values) -> Leaf {
        Leaf {
            values,
            defs: None,
            reps: None,
        }
    }

    impl Leaf {
        fn defs(mut self, defs: &[i16]) -> Self {
            self.defs = Some(defs.to_vec());
            self
        }

        fn reps(mut self, reps: &[i16]) -> Self {
            self.reps = Some(reps.to_vec());
            self
        }
    }

    fn text(items: &[&str]) -> Values {
        Values::Bytes(
            items
                .iter()
                .map(|s| ByteArray::from(s.as_bytes().to_vec()))
                .collect(),
        )
    }

    fn write_groups(
        path: &Path,
        schema: &str,
        props: WriterProperties,
        groups: Vec<Vec<Leaf>>,
    ) -> ParquetMetaData {
        let mut file = SerializedFileWriter::new(
            File::create(path).unwrap(),
            Arc::new(parse_message_type(schema).unwrap()),
            Arc::new(props),
        )
        .unwrap();
        for group in groups {
            let mut rg = file.next_row_group().unwrap();
            for leaf in group {
                let mut column = rg.next_column().unwrap().unwrap();
                let defs = leaf.defs.as_deref();
                let reps = leaf.reps.as_deref();
                match (column.untyped(), &leaf.values) {
                    (ColumnWriter::BoolColumnWriter(w), Values::Bool(v)) => {
                        w.write_batch(v, defs, reps).unwrap();
                    }
                    (ColumnWriter::Int32ColumnWriter(w), Values::I32(v)) => {
                        w.write_batch(v, defs, reps).unwrap();
                    }
                    (ColumnWriter::Int64ColumnWriter(w), Values::I64(v)) => {
                        w.write_batch(v, defs, reps).unwrap();
                    }
                    (ColumnWriter::Int96ColumnWriter(w), Values::I96(v)) => {
                        w.write_batch(v, defs, reps).unwrap();
                    }
                    (ColumnWriter::FloatColumnWriter(w), Values::F32(v)) => {
                        w.write_batch(v, defs, reps).unwrap();
                    }
                    (ColumnWriter::DoubleColumnWriter(w), Values::F64(v)) => {
                        w.write_batch(v, defs, reps).unwrap();
                    }
                    (ColumnWriter::ByteArrayColumnWriter(w), Values::Bytes(v)) => {
                        w.write_batch(v, defs, reps).unwrap();
                    }
                    (ColumnWriter::FixedLenByteArrayColumnWriter(w), Values::Fixed(v)) => {
                        w.write_batch(v, defs, reps).unwrap();
                    }
                    _ => panic!("leaf values do not match the column's physical type"),
                }
                column.close().unwrap();
            }
            rg.close().unwrap();
        }
        file.close().unwrap()
    }

    #[test]
    fn fallback_checks_local_and_resident_pages() {
        use goose_ir::ErrorCode::DataCorruption;
        use goose_parquet::ColumnChunkSlice;
        use goose_parquet::decoder::fallback::open_slice_column_reader;
        use parquet::file::properties::WriterVersion;

        let dir = Scratch::new("fallback");
        let gzip =
            || WriterProperties::builder().set_compression(Compression::GZIP(Default::default()));
        let split = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_encoding(Encoding::BYTE_STREAM_SPLIT);
        for (ty, values, props, offset, old, new) in [
            ("INT32 x", Values::I32((0..40).collect()), gzip(), 16, 0, 4),
            (
                "BYTE_ARRAY x (UTF8)",
                text(&[&"x".repeat(252)]),
                gzip(),
                8,
                4,
                0,
            ),
            ("INT64 x", Values::I64(vec![1; 40]), split, 24, 0, 16),
        ] {
            let path = dir.file(&format!("page-{offset}.parquet"));
            let meta = write_groups(
                &path,
                &format!("message s {{ REQUIRED {ty}; }}"),
                props.set_dictionary_enabled(false).build(),
                vec![vec![leaf(values)]],
            );
            let mut bytes = fs::read(&path).unwrap();
            assert_eq!(bytes[offset], old);
            bytes[offset] = new;
            fs::write(&path, &bytes).unwrap();
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            assert_eq!(
                scan(&table, None, &[], 100).unwrap_err().code,
                DataCorruption
            );
            let rg = meta.row_group(0);
            let (start, len) = rg.column(0).byte_range();
            let file = bytes::Bytes::from(bytes);
            let chunk = ColumnChunkSlice::from_bytes(
                file.slice(start as usize..(start + len) as usize),
                start,
                file.len() as u64,
            );
            let err = open_slice_column_reader(rg, 0, chunk).err().unwrap();
            assert_eq!(err.code, DataCorruption);
        }
    }

    pub(super) fn malformed_delta_key(path: &Path) {
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::DELTA_BYTE_ARRAY)
            .build();
        let meta = write_groups(
            path,
            "message s { REQUIRED BYTE_ARRAY k (UTF8) = 2; }",
            props,
            vec![vec![leaf(text(&["key"]))]],
        );
        let (start, len) = meta.row_group(0).column(0).byte_range();
        let mut bytes = fs::read(path).unwrap();
        let end = (start + len) as usize;
        assert_eq!(&bytes[end - 3..end], b"key");
        bytes[end - 4] = 8; // Four suffix bytes declared, three present.
        fs::write(path, bytes).unwrap();
    }

    fn props(dictionary: bool) -> WriterProperties {
        WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build()
    }

    /// Replaces the footer with `metadata` after letting `edit` rewrite each column chunk.
    /// `tail` is appended after the original data pages; `edit` receives its file offset.
    /// `row_count` overrides every row group's declared row count.
    fn rewrite_footer(
        path: &Path,
        metadata: ParquetMetaData,
        tail: &[u8],
        row_count: Option<i64>,
        mut edit: impl FnMut(
            usize,
            usize,
            u64,
            ColumnChunkMetaDataBuilder,
        ) -> ColumnChunkMetaDataBuilder,
    ) {
        let mut bytes = fs::read(path).unwrap();
        let end = bytes.len() - 8;
        let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
        bytes.truncate(end - footer_len);
        let tail_offset = bytes.len() as u64;
        bytes.extend_from_slice(tail);
        let mut builder = metadata.into_builder().set_page_index(None);
        let groups = builder
            .take_row_groups()
            .into_iter()
            .enumerate()
            .map(|(rg, group)| {
                let mut group = group.into_builder();
                let columns = group
                    .take_columns()
                    .into_iter()
                    .enumerate()
                    .map(|(col, chunk)| {
                        edit(rg, col, tail_offset, chunk.into_builder())
                            .build()
                            .unwrap()
                    })
                    .collect();
                let group = group.set_column_metadata(columns);
                match row_count {
                    Some(rows) => group.set_num_rows(rows),
                    None => group,
                }
                .build()
                .unwrap()
            })
            .collect();
        let metadata = builder.set_row_groups(groups).build();
        ParquetMetaDataWriter::new(&mut bytes, &metadata)
            .finish()
            .unwrap();
        fs::write(path, bytes).unwrap();
    }

    type Rows = Vec<Vec<ScalarValue>>;

    fn scan(
        table: &ParquetTableSource,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_rows: usize,
    ) -> exn::Result<Rows, IoError> {
        let (morsels, _) = table.plan_morsels(goose_vector::ScanPlanRequest::new(
            projection,
            filters,
            morsel_rows,
        ))?;
        let mut rows = Vec::new();
        for morsel in &morsels {
            for batch in table.read_morsel(morsel, 3)? {
                let batch = batch.compact();
                for row in 0..batch.num_rows {
                    rows.push(
                        (0..batch.columns.len())
                            .map(|c| batch.column(c).get_scalar(row))
                            .collect(),
                    );
                }
            }
        }
        Ok(rows)
    }

    /// Debug text distinguishes -0.0 from 0.0 and compares NaN by spelling.
    fn render(value: &ScalarValue) -> String {
        match value {
            ScalarValue::Variant(v) => v.to_json_string(),
            other => format!("{other:?}"),
        }
    }

    fn render_rows(rows: &Rows) -> Vec<Vec<String>> {
        rows.iter()
            .map(|row| row.iter().map(render).collect())
            .collect()
    }

    fn json(text: &str) -> String {
        goose_ir::variant::parse_json(text)
            .unwrap()
            .to_json_string()
    }

    fn cmp(name: &str, op: BinaryOp, value: ScalarValue) -> Expr {
        Expr::BinaryExpr {
            left: Box::new(col(name)),
            op,
            right: Box::new(lit(value)),
            data_type: DataType::Boolean,
        }
    }

    /// A single-column predicate together with its SQL truth function.
    enum Pred {
        Cmp(&'static str, BinaryOp, ScalarValue),
        IsNull(&'static str),
        NotNull(&'static str),
    }

    impl Pred {
        fn column(&self) -> &'static str {
            match self {
                Pred::Cmp(name, ..) | Pred::IsNull(name) | Pred::NotNull(name) => name,
            }
        }

        fn expr(&self) -> Expr {
            match self {
                Pred::Cmp(name, op, value) => cmp(name, *op, value.clone()),
                Pred::IsNull(name) => Expr::IsNull(Box::new(col(*name))),
                Pred::NotNull(name) => Expr::IsNotNull(Box::new(col(*name))),
            }
        }

        fn holds(&self, value: &ScalarValue) -> bool {
            match self {
                Pred::IsNull(_) => value.is_null(),
                Pred::NotNull(_) => !value.is_null(),
                Pred::Cmp(_, op, literal) => match value.sql_partial_cmp(literal) {
                    None => false,
                    Some(ord) => match op {
                        BinaryOp::Eq => ord.is_eq(),
                        BinaryOp::NotEq => ord.is_ne(),
                        BinaryOp::Lt => ord.is_lt(),
                        BinaryOp::LtEq => ord.is_le(),
                        BinaryOp::Gt => ord.is_gt(),
                        BinaryOp::GtEq => ord.is_ge(),
                        other => panic!("unsupported comparison {other:?}"),
                    },
                },
            }
        }
    }

    /// Scans `key` and the filtered column under `pred` and checks the matching keys. A
    /// source may return extra rows for an advisory filter, but must never drop a match
    /// and must return exactly the matches when it reports the filter as exact.
    fn assert_filter(table: &ParquetTableSource, key: &str, pred: &Pred, expected: &[ScalarValue]) {
        let schema = table.schema();
        let key_idx = schema.index_of(key).unwrap();
        let probe_idx = schema.index_of(pred.column()).unwrap();
        let projection = if key_idx == probe_idx {
            vec![key_idx]
        } else {
            vec![key_idx, probe_idx]
        };
        let probe_pos = projection.len() - 1;
        let filter = pred.expr();
        let exact = table.supports_exact_filter(&filter);
        let expected: Vec<String> = expected.iter().map(render).collect();
        for morsel_rows in [1, 2, 4096] {
            let rows = scan(
                table,
                Some(projection.as_slice()),
                std::slice::from_ref(&filter),
                morsel_rows,
            )
            .unwrap();
            let kept: Vec<String> = rows
                .iter()
                .filter(|row| pred.holds(&row[probe_pos]))
                .map(|row| render(&row[0]))
                .collect();
            assert_eq!(
                kept, expected,
                "filter {filter:?}, morsel rows {morsel_rows}"
            );
            if exact {
                assert_eq!(
                    rows.len(),
                    kept.len(),
                    "exact filter {filter:?} kept extra rows"
                );
                // The filter column need not be projected for an exact filter.
                let unprojected = scan(
                    table,
                    Some(&[key_idx]),
                    std::slice::from_ref(&filter),
                    morsel_rows,
                )
                .unwrap();
                let keys: Vec<String> = unprojected.iter().map(|row| render(&row[0])).collect();
                assert_eq!(keys, expected, "unprojected exact filter {filter:?}");
            }
        }
    }

    #[test]
    fn zero_row_files_and_row_groups_scan_cleanly() {
        let dir = Scratch::new("zero-rows");
        let flat = "message m { required int32 id; optional binary name (STRING); }";
        let nested = "message m {
            required int32 id;
            optional binary name (STRING);
            optional group l (LIST) { repeated group list { optional int32 element; } }
        }";
        for (schema, has_list) in [(flat, false), (nested, true)] {
            for dictionary in [false, true] {
                let empty_leaves = || {
                    let mut leaves = vec![leaf(Values::I32(vec![])), leaf(text(&[])).defs(&[])];
                    if has_list {
                        leaves.push(leaf(Values::I32(vec![])).defs(&[]).reps(&[]));
                    }
                    leaves
                };
                // A file with no row groups at all.
                let none = dir.file(&format!("none-{has_list}-{dictionary}.parquet"));
                write_groups(&none, schema, props(dictionary), vec![]);
                // An empty row group followed by data and another empty row group.
                let mixed = dir.file(&format!("mixed-{has_list}-{dictionary}.parquet"));
                let mut data = vec![
                    leaf(Values::I32(vec![1, 2])),
                    leaf(text(&["a"])).defs(&[1, 0]),
                ];
                if has_list {
                    data.push(leaf(Values::I32(vec![5])).defs(&[3, 0]).reps(&[0, 0]));
                }
                write_groups(
                    &mixed,
                    schema,
                    props(dictionary),
                    vec![empty_leaves(), data, empty_leaves()],
                );

                for (path, expected_ids) in [(&none, vec![]), (&mixed, vec![1, 2])] {
                    let table = ParquetTableSource::open("t", vec![path.clone()]).unwrap();
                    assert_eq!(table.schema().len(), if has_list { 3 } else { 2 });
                    let rows = scan(&table, None, &[], 2).unwrap();
                    let ids: Vec<_> = rows.iter().map(|row| row[0].clone()).collect();
                    let expected: Vec<_> = expected_ids
                        .iter()
                        .map(|&id| ScalarValue::Int32(id))
                        .collect();
                    assert_eq!(ids, expected, "{}", path.display());
                    let count = scan(&table, Some(&[]), &[], 2).unwrap().len();
                    assert_eq!(count, expected_ids.len());
                    for pred in [
                        Pred::Cmp("id", BinaryOp::Eq, ScalarValue::Int32(2)),
                        Pred::IsNull("name"),
                        Pred::Cmp("name", BinaryOp::Eq, ScalarValue::Utf8("a".into())),
                    ] {
                        let expected: Vec<_> = rows
                            .iter()
                            .filter(|row| {
                                pred.holds(&row[table.schema().index_of(pred.column()).unwrap()])
                            })
                            .map(|row| row[0].clone())
                            .collect();
                        assert_filter(&table, "id", &pred, &expected);
                    }
                }
            }
        }

        // The engine's own writer emits a valid file with no row groups for empty input.
        let schema = Schema::new(vec![
            Field::new("k", DataType::UInt64, true),
            Field::new("v", DataType::Variant, true),
        ]);
        let empty = dir.file("written-empty.parquet");
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::UInt64, &[]).unwrap(),
                Vector::from_scalars(&DataType::Variant, &[]).unwrap(),
            ],
        )
        .unwrap();
        goose_io::write_parquet_file(&empty, &schema, &[batch], 16).unwrap();
        let table = ParquetTableSource::open("t", vec![empty]).unwrap();
        assert_eq!(table.schema().fields[0].data_type, DataType::UInt64);
        assert_eq!(table.schema().fields[1].data_type, DataType::Variant);
        assert!(scan(&table, None, &[], 8).unwrap().is_empty());
        assert!(
            scan(
                &table,
                None,
                &[cmp("k", BinaryOp::Gt, ScalarValue::UInt64(1))],
                8
            )
            .unwrap()
            .is_empty()
        );
    }

    #[test]
    fn integer_annotations_preserve_unsigned_and_narrow_values() {
        let dir = Scratch::new("integers");
        let schema = "message m {
            required int32 id;
            required int32 i8 (INTEGER(8,true));
            required int32 i16 (INTEGER(16,true));
            required int32 u8 (INTEGER(8,false));
            required int32 u16 (INTEGER(16,false));
            required int32 u32 (INTEGER(32,false));
            required int64 u64 (INTEGER(64,false));
            required int32 lu8 (UINT_8);
            required int64 lu64 (UINT_64);
        }";
        let group = |ids: [i32; 2],
                     i8s: [i32; 2],
                     i16s: [i32; 2],
                     u8s: [i32; 2],
                     u16s: [i32; 2],
                     u32s: [i32; 2],
                     u64s: [i64; 2]| {
            vec![
                leaf(Values::I32(ids.to_vec())),
                leaf(Values::I32(i8s.to_vec())),
                leaf(Values::I32(i16s.to_vec())),
                leaf(Values::I32(u8s.to_vec())),
                leaf(Values::I32(u16s.to_vec())),
                leaf(Values::I32(u32s.to_vec())),
                leaf(Values::I64(u64s.to_vec())),
                leaf(Values::I32(u8s.to_vec())),
                leaf(Values::I64(u64s.to_vec())),
            ]
        };
        for dictionary in [false, true] {
            let path = dir.file(&format!("ints-{dictionary}.parquet"));
            write_groups(
                &path,
                schema,
                props(dictionary),
                vec![
                    group(
                        [0, 1],
                        [-128, 0],
                        [-32768, 1],
                        [0, 1],
                        [0, 1],
                        [0, 1],
                        [0, 1],
                    ),
                    group(
                        [2, 3],
                        [127, -1],
                        [32767, 2],
                        [255, 200],
                        [65535, 40000],
                        [-1, i32::MIN],
                        [-1, i64::MIN],
                    ),
                ],
            );
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            let types: Vec<_> = table
                .schema()
                .fields
                .iter()
                .map(|f| f.data_type.clone())
                .collect();
            assert_eq!(
                types,
                [
                    DataType::Int32,
                    DataType::Int8,
                    DataType::Int16,
                    DataType::UInt8,
                    DataType::UInt16,
                    DataType::UInt32,
                    DataType::UInt64,
                    DataType::UInt8,
                    DataType::UInt64,
                ]
            );
            let rows = scan(&table, None, &[], 4096).unwrap();
            assert_eq!(
                rows[3],
                vec![
                    ScalarValue::Int32(3),
                    ScalarValue::Int8(-1),
                    ScalarValue::Int16(2),
                    ScalarValue::UInt8(200),
                    ScalarValue::UInt16(40000),
                    ScalarValue::UInt32(1 << 31),
                    ScalarValue::UInt64(1 << 63),
                    ScalarValue::UInt8(200),
                    ScalarValue::UInt64(1 << 63),
                ]
            );
            assert_eq!(rows[2][5], ScalarValue::UInt32(u32::MAX));
            assert_eq!(rows[2][6], ScalarValue::UInt64(u64::MAX));
            assert_eq!(rows[0][1], ScalarValue::Int8(i8::MIN));
            assert_eq!(rows[0][2], ScalarValue::Int16(i16::MIN));

            let ids = |ids: &[i32]| {
                ids.iter()
                    .map(|&i| ScalarValue::Int32(i))
                    .collect::<Vec<_>>()
            };
            for (pred, expected) in [
                (
                    Pred::Cmp("u64", BinaryOp::Gt, ScalarValue::UInt64(1)),
                    ids(&[2, 3]),
                ),
                (
                    Pred::Cmp("u64", BinaryOp::Eq, ScalarValue::UInt64(u64::MAX)),
                    ids(&[2]),
                ),
                (
                    Pred::Cmp("u64", BinaryOp::GtEq, ScalarValue::UInt64(1 << 63)),
                    ids(&[2, 3]),
                ),
                (
                    Pred::Cmp("u64", BinaryOp::Lt, ScalarValue::UInt64(1 << 63)),
                    ids(&[0, 1]),
                ),
                (
                    Pred::Cmp("u64", BinaryOp::Gt, ScalarValue::Int64(5)),
                    ids(&[2, 3]),
                ),
                (
                    Pred::Cmp("lu64", BinaryOp::Gt, ScalarValue::UInt64(1)),
                    ids(&[2, 3]),
                ),
                (
                    Pred::Cmp("u32", BinaryOp::Gt, ScalarValue::UInt32(2_000_000_000)),
                    ids(&[2, 3]),
                ),
                (
                    Pred::Cmp("u32", BinaryOp::LtEq, ScalarValue::UInt32(1)),
                    ids(&[0, 1]),
                ),
                (
                    Pred::Cmp("u8", BinaryOp::Eq, ScalarValue::UInt8(255)),
                    ids(&[2]),
                ),
                (
                    Pred::Cmp("lu8", BinaryOp::Gt, ScalarValue::UInt8(100)),
                    ids(&[2, 3]),
                ),
                (
                    Pred::Cmp("u16", BinaryOp::GtEq, ScalarValue::UInt16(40000)),
                    ids(&[2, 3]),
                ),
                (
                    Pred::Cmp("i8", BinaryOp::Lt, ScalarValue::Int8(0)),
                    ids(&[0, 3]),
                ),
                (
                    Pred::Cmp("i16", BinaryOp::Eq, ScalarValue::Int16(i16::MAX)),
                    ids(&[2]),
                ),
            ] {
                assert_filter(&table, "id", &pred, &expected);
            }
        }
    }

    #[test]
    fn float_specials_survive_scan_and_stats_pruning() {
        let dir = Scratch::new("floats");
        let schema = "message m {
            required int32 id;
            required double d;
            required float f;
            required fixed_len_byte_array(2) h (FLOAT16);
        }";
        let half = |v: f64| -> FixedLenByteArray {
            let bits: u16 = if v.is_nan() {
                0x7e00
            } else if v == f64::INFINITY {
                0x7c00
            } else if v == f64::NEG_INFINITY {
                0xfc00
            } else if v == 1.5 {
                0x3e00
            } else if v.is_sign_negative() {
                0x8000
            } else {
                0
            };
            FixedLenByteArray::from(bits.to_le_bytes().to_vec())
        };
        let groups: [&[f64]; 5] = [
            &[-0.0],
            &[0.0],
            &[f64::NAN, f64::INFINITY],
            &[f64::NEG_INFINITY, 1.5],
            &[f64::NAN],
        ];
        for (dictionary, legacy_zero_bounds) in [(false, false), (true, false), (false, true)] {
            let path = dir.file(&format!("floats-{dictionary}-{legacy_zero_bounds}.parquet"));
            let mut next = 0;
            let metadata = write_groups(
                &path,
                schema,
                props(dictionary),
                groups
                    .iter()
                    .map(|values| {
                        let ids = (next..next + values.len() as i32).collect();
                        next += values.len() as i32;
                        vec![
                            leaf(Values::I32(ids)),
                            leaf(Values::F64(values.to_vec())),
                            leaf(Values::F32(values.iter().map(|&v| v as f32).collect())),
                            leaf(Values::Fixed(values.iter().map(|&v| half(v)).collect())),
                        ]
                    })
                    .collect(),
            );
            if legacy_zero_bounds {
                // Older writers record +0.0 for both bounds of a chunk holding -0.0, and -0.0 for
                // a chunk holding +0.0.
                rewrite_footer(&path, metadata, &[], None, |rg, col, _, chunk| {
                    let zero = match rg {
                        0 => 0.0,
                        1 => -0.0,
                        _ => return chunk,
                    };
                    match col {
                        1 => chunk.set_statistics(Statistics::double(
                            Some(zero),
                            Some(zero),
                            None,
                            Some(0),
                            false,
                        )),
                        2 => chunk.set_statistics(Statistics::float(
                            Some(zero as f32),
                            Some(zero as f32),
                            None,
                            Some(0),
                            false,
                        )),
                        _ => chunk,
                    }
                });
            }
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            let rows = render_rows(&scan(&table, Some(&[1, 2, 3]), &[], 4096).unwrap());
            assert_eq!(
                rows,
                [
                    ["Float64(-0.0)", "Float32(-0.0)", "Float32(-0.0)"],
                    ["Float64(0.0)", "Float32(0.0)", "Float32(0.0)"],
                    ["Float64(NaN)", "Float32(NaN)", "Float32(NaN)"],
                    ["Float64(inf)", "Float32(inf)", "Float32(inf)"],
                    ["Float64(-inf)", "Float32(-inf)", "Float32(-inf)"],
                    ["Float64(1.5)", "Float32(1.5)", "Float32(1.5)"],
                    ["Float64(NaN)", "Float32(NaN)", "Float32(NaN)"],
                ]
            );
            let ids = |ids: &[i32]| {
                ids.iter()
                    .map(|&i| ScalarValue::Int32(i))
                    .collect::<Vec<_>>()
            };
            for column in ["d", "f", "h"] {
                let value = |v: f64| {
                    if column == "d" {
                        ScalarValue::Float64(v)
                    } else {
                        ScalarValue::Float32(v as f32)
                    }
                };
                for (op, literal, expected) in [
                    (BinaryOp::Eq, 0.0, ids(&[0, 1])),
                    (BinaryOp::Eq, -0.0, ids(&[0, 1])),
                    (BinaryOp::Lt, 0.0, ids(&[4])),
                    (BinaryOp::LtEq, -0.0, ids(&[0, 1, 4])),
                    (BinaryOp::Gt, -0.0, ids(&[2, 3, 5, 6])),
                    (BinaryOp::Gt, 1.5, ids(&[2, 3, 6])),
                    (BinaryOp::GtEq, f64::INFINITY, ids(&[2, 3, 6])),
                    (BinaryOp::Eq, f64::NAN, ids(&[2, 6])),
                    (BinaryOp::Lt, f64::NAN, ids(&[0, 1, 3, 4, 5])),
                    (BinaryOp::NotEq, 0.0, ids(&[2, 3, 4, 5, 6])),
                    (BinaryOp::Eq, f64::NEG_INFINITY, ids(&[4])),
                ] {
                    let name = match column {
                        "d" => "d",
                        "f" => "f",
                        _ => "h",
                    };
                    let pred = Pred::Cmp(name, op, value(literal));
                    assert_filter(&table, "id", &pred, &expected);
                }
            }
        }
    }

    fn be_bytes(value: i128, width: usize) -> Vec<u8> {
        value.to_be_bytes()[16 - width..].to_vec()
    }

    /// Shortest big-endian two's-complement encoding.
    fn minimal_be(value: i128) -> Vec<u8> {
        let bytes = value.to_be_bytes();
        let mut start = 0;
        while start < 15
            && ((bytes[start] == 0 && bytes[start + 1] & 0x80 == 0)
                || (bytes[start] == 0xff && bytes[start + 1] & 0x80 != 0))
        {
            start += 1;
        }
        bytes[start..].to_vec()
    }

    #[test]
    fn decimal_storage_variants_roundtrip_and_filter() {
        let dir = Scratch::new("decimals");
        let schema = "message m {
            required int32 id;
            required int32 d9 (DECIMAL(9,2));
            required int64 d18 (DECIMAL(18,4));
            optional fixed_len_byte_array(16) d38 (DECIMAL(38,10));
            optional binary dv (DECIMAL(38,0));
            optional fixed_len_byte_array(5) d10 (DECIMAL(10,3));
        }";
        let max38 = 10i128.pow(38) - 1;
        let max18 = 10i64.pow(18) - 1;
        let fixed = |values: &[i128], width| {
            Values::Fixed(
                values
                    .iter()
                    .map(|&v| FixedLenByteArray::from(be_bytes(v, width)))
                    .collect(),
            )
        };
        let var = |values: &[i128]| {
            Values::Bytes(
                values
                    .iter()
                    .map(|&v| ByteArray::from(minimal_be(v)))
                    .collect(),
            )
        };
        for dictionary in [false, true] {
            let path = dir.file(&format!("decimals-{dictionary}.parquet"));
            write_groups(
                &path,
                schema,
                props(dictionary),
                vec![
                    vec![
                        leaf(Values::I32(vec![0, 1])),
                        leaf(Values::I32(vec![999_999_999, -999_999_999])),
                        leaf(Values::I64(vec![max18, -max18])),
                        leaf(fixed(&[max38], 16)).defs(&[1, 0]),
                        leaf(var(&[-max38, 128])).defs(&[1, 1]),
                        leaf(fixed(&[-1, 9_999_999_999], 5)).defs(&[1, 1]),
                    ],
                    vec![
                        leaf(Values::I32(vec![2, 3])),
                        leaf(Values::I32(vec![0, -1])),
                        leaf(Values::I64(vec![1, -10_000])),
                        leaf(fixed(&[-max38, -1], 16)).defs(&[1, 1]),
                        leaf(var(&[-128])).defs(&[0, 1]),
                        leaf(fixed(&[-9_999_999_999], 5)).defs(&[1, 0]),
                    ],
                ],
            );
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            let rows = scan(&table, None, &[], 4096).unwrap();
            let null = |p, s| ScalarValue::Null(DataType::Decimal(p, s));
            let dec = |v, p, s| ScalarValue::Decimal128(v, p, s);
            assert_eq!(
                rows,
                vec![
                    vec![
                        ScalarValue::Int32(0),
                        dec(999_999_999, 9, 2),
                        dec(i128::from(max18), 18, 4),
                        dec(max38, 38, 10),
                        dec(-max38, 38, 0),
                        dec(-1, 10, 3),
                    ],
                    vec![
                        ScalarValue::Int32(1),
                        dec(-999_999_999, 9, 2),
                        dec(-i128::from(max18), 18, 4),
                        null(38, 10),
                        dec(128, 38, 0),
                        dec(9_999_999_999, 10, 3),
                    ],
                    vec![
                        ScalarValue::Int32(2),
                        dec(0, 9, 2),
                        dec(1, 18, 4),
                        dec(-max38, 38, 10),
                        null(38, 0),
                        dec(-9_999_999_999, 10, 3),
                    ],
                    vec![
                        ScalarValue::Int32(3),
                        dec(-1, 9, 2),
                        dec(-10_000, 18, 4),
                        dec(-1, 38, 10),
                        dec(-128, 38, 0),
                        null(10, 3),
                    ],
                ]
            );
            let ids = |ids: &[i32]| {
                ids.iter()
                    .map(|&i| ScalarValue::Int32(i))
                    .collect::<Vec<_>>()
            };
            for (pred, expected) in [
                (Pred::Cmp("d38", BinaryOp::Lt, dec(0, 38, 10)), ids(&[2, 3])),
                (
                    Pred::Cmp("d38", BinaryOp::Eq, dec(max38, 38, 10)),
                    ids(&[0]),
                ),
                (Pred::Cmp("dv", BinaryOp::Eq, dec(-max38, 38, 0)), ids(&[0])),
                (Pred::Cmp("dv", BinaryOp::Lt, dec(0, 38, 0)), ids(&[0, 3])),
                (Pred::Cmp("d9", BinaryOp::Gt, dec(0, 9, 2)), ids(&[0])),
                (Pred::Cmp("d9", BinaryOp::Lt, dec(0, 9, 2)), ids(&[1, 3])),
                (
                    Pred::Cmp("d18", BinaryOp::GtEq, dec(1, 18, 4)),
                    ids(&[0, 2]),
                ),
                (Pred::Cmp("d10", BinaryOp::Gt, dec(0, 10, 3)), ids(&[1])),
                (Pred::IsNull("d10"), ids(&[3])),
                (Pred::IsNull("d38"), ids(&[1])),
                (Pred::NotNull("dv"), ids(&[0, 1, 3])),
            ] {
                assert_filter(&table, "id", &pred, &expected);
            }
        }
    }

    fn int96(julian_day: u32, nanos: u64) -> Int96 {
        let mut value = Int96::new();
        value.set_data(nanos as u32, (nanos >> 32) as u32, julian_day);
        value
    }

    #[test]
    fn temporal_annotations_convert_units_before_filtering() {
        const EPOCH_DAY: u32 = 2_440_588;
        let dir = Scratch::new("temporal");
        let schema = "message m {
            required int32 id;
            required int32 day (DATE);
            required int64 ms (TIMESTAMP(MILLIS,true));
            required int64 us (TIMESTAMP(MICROS,false));
            required int64 ns (TIMESTAMP(NANOS,true));
            required int64 lms (TIMESTAMP_MILLIS);
            required int96 legacy;
            optional int64 ns_local (TIMESTAMP(NANOS,false));
            required int32 tms (TIME(MILLIS,true));
            required int64 tns (TIME(NANOS,false));
        }";
        for dictionary in [false, true] {
            let path = dir.file(&format!("temporal-{dictionary}.parquet"));
            write_groups(
                &path,
                schema,
                props(dictionary),
                vec![
                    vec![
                        leaf(Values::I32(vec![0, 1])),
                        leaf(Values::I32(vec![-719_162, -1])),
                        leaf(Values::I64(vec![-1, 0])),
                        leaf(Values::I64(vec![-1, 0])),
                        leaf(Values::I64(vec![-1, 999])),
                        leaf(Values::I64(vec![-1_000, 0])),
                        leaf(Values::I96(vec![
                            int96(EPOCH_DAY - 1, 86_399_999_999_000),
                            int96(EPOCH_DAY, 0),
                        ])),
                        leaf(Values::I64(vec![])).defs(&[0, 0]),
                        leaf(Values::I32(vec![0, 1])),
                        leaf(Values::I64(vec![0, 999])),
                    ],
                    vec![
                        leaf(Values::I32(vec![2, 3])),
                        leaf(Values::I32(vec![0, 19_000])),
                        leaf(Values::I64(vec![1, 1_700_000_000_000])),
                        leaf(Values::I64(vec![1, i64::MAX])),
                        leaf(Values::I64(vec![1_000, 1_999])),
                        leaf(Values::I64(vec![5, 7])),
                        leaf(Values::I96(vec![
                            int96(EPOCH_DAY, 1_000),
                            int96(EPOCH_DAY, 1_999),
                        ])),
                        leaf(Values::I64(vec![-1_001])).defs(&[1, 0]),
                        leaf(Values::I32(vec![999, 86_399_999])),
                        leaf(Values::I64(vec![1_000, 1_999])),
                    ],
                ],
            );
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            let ts = ScalarValue::TimestampMicros;
            let rows = scan(&table, None, &[], 4096).unwrap();
            let column = |c: usize| rows.iter().map(|row| row[c].clone()).collect::<Vec<_>>();
            assert_eq!(
                column(1),
                [-719_162, -1, 0, 19_000].map(ScalarValue::Date32)
            );
            assert_eq!(column(2), [-1_000, 0, 1_000, 1_700_000_000_000_000].map(ts));
            assert_eq!(column(3), [-1, 0, 1, i64::MAX].map(ts));
            assert_eq!(column(4), [-1, 0, 1, 1].map(ts));
            assert_eq!(column(5), [-1_000_000, 0, 5_000, 7_000].map(ts));
            assert_eq!(column(6), [-1, 0, 1, 1].map(ts));
            assert_eq!(
                column(7),
                [
                    ScalarValue::Null(DataType::TimestampMicros),
                    ScalarValue::Null(DataType::TimestampMicros),
                    ts(-2),
                    ScalarValue::Null(DataType::TimestampMicros),
                ]
            );
            assert_eq!(
                column(8),
                [0, 1_000, 999_000, 86_399_999_000].map(ScalarValue::Int64)
            );
            assert_eq!(column(9), [0, 0, 1, 1].map(ScalarValue::Int64));
            let ids = |ids: &[i32]| {
                ids.iter()
                    .map(|&i| ScalarValue::Int32(i))
                    .collect::<Vec<_>>()
            };
            for (pred, expected) in [
                (Pred::Cmp("ns", BinaryOp::Eq, ts(1)), ids(&[2, 3])),
                (Pred::Cmp("ns", BinaryOp::Lt, ts(0)), ids(&[0])),
                (Pred::Cmp("ns", BinaryOp::GtEq, ts(0)), ids(&[1, 2, 3])),
                (Pred::Cmp("ms", BinaryOp::Gt, ts(0)), ids(&[2, 3])),
                (Pred::Cmp("ms", BinaryOp::Eq, ts(-1_000)), ids(&[0])),
                (Pred::Cmp("ms", BinaryOp::Eq, ts(-1)), ids(&[])),
                (Pred::Cmp("lms", BinaryOp::Eq, ts(5_000)), ids(&[2])),
                (Pred::Cmp("lms", BinaryOp::LtEq, ts(5)), ids(&[0, 1])),
                (Pred::Cmp("us", BinaryOp::Eq, ts(i64::MAX)), ids(&[3])),
                (Pred::Cmp("legacy", BinaryOp::Eq, ts(1)), ids(&[2, 3])),
                (Pred::Cmp("legacy", BinaryOp::Lt, ts(0)), ids(&[0])),
                (Pred::Cmp("ns_local", BinaryOp::Eq, ts(-2)), ids(&[2])),
                (Pred::IsNull("ns_local"), ids(&[0, 1, 3])),
                (
                    Pred::Cmp("tms", BinaryOp::Eq, ScalarValue::Int64(1_000)),
                    ids(&[1]),
                ),
                (
                    Pred::Cmp("tms", BinaryOp::Gt, ScalarValue::Int64(999)),
                    ids(&[1, 2, 3]),
                ),
                (
                    Pred::Cmp("tns", BinaryOp::Eq, ScalarValue::Int64(1)),
                    ids(&[2, 3]),
                ),
                (
                    Pred::Cmp("tns", BinaryOp::Lt, ScalarValue::Int64(1)),
                    ids(&[0, 1]),
                ),
                (
                    Pred::Cmp("day", BinaryOp::Lt, ScalarValue::Date32(0)),
                    ids(&[0, 1]),
                ),
            ] {
                assert_filter(&table, "id", &pred, &expected);
            }
        }
    }

    #[test]
    fn all_null_columns_and_row_groups_prune_correctly() {
        let dir = Scratch::new("all-null");
        let schema = "message m {
            required int32 id;
            optional int64 v;
            optional binary s (STRING);
            optional double f;
            optional boolean b;
        }";
        for dictionary in [false, true] {
            let path = dir.file(&format!("nulls-{dictionary}.parquet"));
            write_groups(
                &path,
                schema,
                props(dictionary),
                vec![
                    vec![
                        leaf(Values::I32(vec![0, 1])),
                        leaf(Values::I64(vec![])).defs(&[0, 0]),
                        leaf(text(&[])).defs(&[0, 0]),
                        leaf(Values::F64(vec![])).defs(&[0, 0]),
                        leaf(Values::Bool(vec![])).defs(&[0, 0]),
                    ],
                    vec![
                        leaf(Values::I32(vec![2, 3])),
                        leaf(Values::I64(vec![5])).defs(&[0, 1]),
                        leaf(text(&["a"])).defs(&[0, 1]),
                        leaf(Values::F64(vec![f64::NAN])).defs(&[0, 1]),
                        leaf(Values::Bool(vec![false])).defs(&[0, 1]),
                    ],
                    vec![
                        leaf(Values::I32(vec![4, 5])),
                        leaf(Values::I64(vec![7, 8])).defs(&[1, 1]),
                        leaf(text(&[])).defs(&[0, 0]),
                        leaf(Values::F64(vec![-1.0])).defs(&[1, 0]),
                        leaf(Values::Bool(vec![true])).defs(&[0, 1]),
                    ],
                ],
            );
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            let ids = |ids: &[i32]| {
                ids.iter()
                    .map(|&i| ScalarValue::Int32(i))
                    .collect::<Vec<_>>()
            };
            for (pred, expected) in [
                (Pred::IsNull("v"), ids(&[0, 1, 2])),
                (Pred::NotNull("v"), ids(&[3, 4, 5])),
                (
                    Pred::Cmp("v", BinaryOp::Eq, ScalarValue::Int64(5)),
                    ids(&[3]),
                ),
                (
                    Pred::Cmp("v", BinaryOp::Gt, ScalarValue::Int64(0)),
                    ids(&[3, 4, 5]),
                ),
                (
                    Pred::Cmp("v", BinaryOp::NotEq, ScalarValue::Int64(7)),
                    ids(&[3, 5]),
                ),
                (Pred::IsNull("s"), ids(&[0, 1, 2, 4, 5])),
                (
                    Pred::Cmp("s", BinaryOp::Eq, ScalarValue::Utf8("a".into())),
                    ids(&[3]),
                ),
                (
                    Pred::Cmp("s", BinaryOp::LtEq, ScalarValue::Utf8("".into())),
                    ids(&[]),
                ),
                (Pred::IsNull("f"), ids(&[0, 1, 2, 5])),
                (
                    Pred::Cmp("f", BinaryOp::Gt, ScalarValue::Float64(0.0)),
                    ids(&[3]),
                ),
                (
                    Pred::Cmp("f", BinaryOp::Lt, ScalarValue::Float64(0.0)),
                    ids(&[4]),
                ),
                (
                    Pred::Cmp("b", BinaryOp::Eq, ScalarValue::Boolean(false)),
                    ids(&[3]),
                ),
                (Pred::IsNull("b"), ids(&[0, 1, 2, 4])),
            ] {
                assert_filter(&table, "id", &pred, &expected);
            }
            assert_eq!(
                scan(&table, Some(&[]), &[Pred::IsNull("v").expr()], 4096)
                    .unwrap()
                    .len(),
                3
            );
        }
    }

    pub(super) fn write_clock_with_payload(path: &Path, micros: i64) {
        let clock = leaf(Values::I64(vec![micros]));
        let payload = leaf(Values::I64(vec![7]));
        write_groups(
            path,
            "message m {
                required int64 clock (TIME(MICROS,false)) = 3;
                required group payload = 1 { required int64 n = 2; }
            }",
            props(false),
            vec![vec![clock, payload]],
        );
    }

    const NESTED_SCHEMA: &str = "message m {
        required int32 id;
        optional group l (LIST) { repeated group list { optional int32 element; } }
        optional group legacy (LIST) { repeated int32 element; }
        repeated int32 r;
        optional group s { optional int32 a; optional binary b (STRING); }
        optional group m (MAP) {
            repeated group key_value { required binary key (STRING); optional int32 value; }
        }
    }";

    fn nested_leaves() -> Vec<Leaf> {
        vec![
            leaf(Values::I32(vec![0, 1, 2, 3])),
            leaf(Values::I32(vec![1, 3]))
                .defs(&[3, 2, 3, 1, 0, 2])
                .reps(&[0, 1, 1, 0, 0, 0]),
            leaf(Values::I32(vec![1, 2, 7]))
                .defs(&[2, 2, 1, 0, 2])
                .reps(&[0, 1, 0, 0, 0]),
            leaf(Values::I32(vec![1, 2, 3]))
                .defs(&[1, 1, 0, 1, 0])
                .reps(&[0, 1, 0, 0, 0]),
            leaf(Values::I32(vec![1, 4])).defs(&[2, 1, 0, 2]),
            leaf(text(&["x"])).defs(&[2, 1, 0, 1]),
            leaf(text(&["k1", "k2", "k3"]))
                .defs(&[2, 2, 1, 0, 2])
                .reps(&[0, 1, 0, 0, 0]),
            leaf(Values::I32(vec![1, 3]))
                .defs(&[3, 2, 1, 0, 3])
                .reps(&[0, 1, 0, 0, 0]),
        ]
    }

    #[test]
    fn nested_lists_structs_and_maps_preserve_nulls_and_empties() {
        let dir = Scratch::new("nested");
        for dictionary in [false, true] {
            let path = dir.file(&format!("nested-{dictionary}.parquet"));
            write_groups(
                &path,
                NESTED_SCHEMA,
                props(dictionary),
                vec![nested_leaves()],
            );
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            assert_eq!(table.schema().len(), 6);
            for field in &table.schema().fields[1..] {
                assert_eq!(field.data_type, DataType::Variant, "{}", field.name);
            }
            let null = "Null(Variant)".to_string();
            let expected = vec![
                vec![
                    "Int32(0)".to_string(),
                    json("[1,null,3]"),
                    json("[1,2]"),
                    json("[1,2]"),
                    json(r#"{"a":1,"b":"x"}"#),
                    json(r#"{"k1":1,"k2":null}"#),
                ],
                vec![
                    "Int32(1)".to_string(),
                    json("[]"),
                    json("[]"),
                    json("[]"),
                    json(r#"{"a":null,"b":null}"#),
                    json("{}"),
                ],
                vec![
                    "Int32(2)".to_string(),
                    null.clone(),
                    null.clone(),
                    json("[3]"),
                    null.clone(),
                    null.clone(),
                ],
                vec![
                    "Int32(3)".to_string(),
                    json("[null]"),
                    json("[7]"),
                    json("[]"),
                    json(r#"{"a":4,"b":null}"#),
                    json(r#"{"k3":3}"#),
                ],
            ];
            for morsel_rows in [1, 3, 4096] {
                let rows = render_rows(&scan(&table, None, &[], morsel_rows).unwrap());
                assert_eq!(rows, expected, "morsel rows {morsel_rows}");
            }
            // Each nested root decodes on its own, too.
            for root in 1..6 {
                let rows = render_rows(&scan(&table, Some(&[root]), &[], 4096).unwrap());
                let column: Vec<_> = expected.iter().map(|row| vec![row[root].clone()]).collect();
                assert_eq!(rows, column, "root {root}");
            }
            let rows = render_rows(
                &scan(
                    &table,
                    None,
                    &[cmp("id", BinaryOp::GtEq, ScalarValue::Int32(2))],
                    4096,
                )
                .unwrap(),
            );
            assert_eq!(rows, expected[2..]);
            let ids = |ids: &[i32]| {
                ids.iter()
                    .map(|&i| ScalarValue::Int32(i))
                    .collect::<Vec<_>>()
            };
            assert_filter(&table, "id", &Pred::IsNull("l"), &ids(&[2]));
            assert_filter(&table, "id", &Pred::NotNull("m"), &ids(&[0, 1, 3]));
            assert_filter(&table, "id", &Pred::IsNull("r"), &ids(&[]));
        }
    }

    #[test]
    fn json_root_decodes_identically_beside_nested_columns() {
        let dir = Scratch::new("json-root");
        let path = dir.file("json.parquet");
        write_groups(
            &path,
            "message m {
                required int32 id;
                optional binary j (JSON);
                optional group s { optional int32 a; }
            }",
            props(false),
            vec![vec![
                leaf(Values::I32(vec![0, 1, 2, 3])),
                leaf(text(&[r#"{"k":[1,2]}"#, r#""text""#, "3.5"])).defs(&[1, 0, 1, 1]),
                leaf(Values::I32(vec![1])).defs(&[2, 1, 0, 0]),
            ]],
        );
        let table = ParquetTableSource::open("t", vec![path]).unwrap();
        assert_eq!(table.schema().fields[1].data_type, DataType::Variant);
        let expected = vec![
            json(r#"{"k":[1,2]}"#),
            "Null(Variant)".to_string(),
            json(r#""text""#),
            json("3.5"),
        ];
        // The JSON root alone takes the scalar decoder; beside a structure it shares the
        // structural decoder. Both must parse the text.
        for projection in [&[1][..], &[1, 2], &[0, 1, 2]] {
            let position = projection.iter().position(|&c| c == 1).unwrap();
            let rows = render_rows(&scan(&table, Some(projection), &[], 4096).unwrap());
            let values: Vec<_> = rows.iter().map(|row| row[position].clone()).collect();
            assert_eq!(values, expected, "projection {projection:?}");
        }
        assert_eq!(
            render_rows(&scan(&table, Some(&[2]), &[], 4096).unwrap()),
            [
                vec![json(r#"{"a":1}"#)],
                vec![json(r#"{"a":null}"#)],
                vec!["Null(Variant)".to_string()],
                vec!["Null(Variant)".to_string()],
            ]
        );
    }

    #[test]
    fn embedded_arrow_type_hints_do_not_change_decoded_values() {
        use arrow_array::ArrayRef;
        use arrow_array::Date64Array;
        use arrow_array::Decimal32Array;
        use arrow_array::Decimal64Array;
        use arrow_array::Decimal256Array;
        use arrow_array::DictionaryArray;
        use arrow_array::DurationMillisecondArray;
        use arrow_array::Int32Array;
        use arrow_array::Int64Array;
        use arrow_array::LargeStringArray;
        use arrow_array::RecordBatch;
        use arrow_array::StructArray;
        use arrow_array::Time32SecondArray;
        use arrow_array::types::Int32Type;
        use arrow_buffer::i256;
        use arrow_schema::DataType as ArrowType;
        use arrow_schema::Field as ArrowField;

        let dir = Scratch::new("arrow-hints");
        let path = dir.file("hints.parquet");
        let s = StructArray::from(vec![(
            Arc::new(ArrowField::new("x", ArrowType::Int32, true)),
            Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
        )]);
        fn array(values: impl arrow_array::Array + 'static) -> ArrayRef {
            Arc::new(values)
        }
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", array(Int64Array::from(vec![1, 2, 3]))),
            ("s", array(s)),
            (
                "cat",
                array(
                    vec!["a", "b", "a"]
                        .into_iter()
                        .collect::<DictionaryArray<Int32Type>>(),
                ),
            ),
            (
                "dec32",
                array(
                    Decimal32Array::from(vec![12_345, -1, 0])
                        .with_precision_and_scale(9, 2)
                        .unwrap(),
                ),
            ),
            (
                "dec64",
                array(
                    Decimal64Array::from(vec![1, -2, 3])
                        .with_precision_and_scale(18, 3)
                        .unwrap(),
                ),
            ),
            (
                "dec256",
                array(
                    Decimal256Array::from(vec![
                        i256::from_i128(100),
                        i256::from_i128(-7),
                        i256::from_i128(0),
                    ])
                    .with_precision_and_scale(20, 2)
                    .unwrap(),
                ),
            ),
            (
                "d64",
                array(Date64Array::from(vec![86_400_000, 0, -86_400_000])),
            ),
            ("dur", array(DurationMillisecondArray::from(vec![5, 6, 7]))),
            ("t32", array(Time32SecondArray::from(vec![1, 2, 3]))),
            ("large", array(LargeStringArray::from(vec!["x", "y", "z"]))),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            File::create(&path).unwrap(),
            batch.schema(),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let table = ParquetTableSource::open("t", vec![path]).unwrap();
        let scalar_columns: Vec<usize> = (0..table.schema().len()).filter(|&c| c != 1).collect();
        let flat = render_rows(&scan(&table, Some(&scalar_columns), &[], 4096).unwrap());
        assert_eq!(
            flat[0],
            [
                "Int64(1)",
                "Utf8(\"a\")",
                "Decimal128(12345, 9, 2)",
                "Decimal128(1, 18, 3)",
                "Decimal128(100, 20, 2)",
                "Int64(86400000)",
                "Int64(5)",
                "Int32(1)",
                "Utf8(\"x\")",
            ]
        );
        // Projecting the structure moves every root onto the structural decoder.
        let all = render_rows(&scan(&table, None, &[], 4096).unwrap());
        let without_struct: Vec<Vec<String>> = all
            .iter()
            .map(|row| {
                row.iter()
                    .enumerate()
                    .filter(|(c, _)| *c != 1)
                    .map(|(_, v)| v.clone())
                    .collect()
            })
            .collect();
        assert_eq!(without_struct, flat);
        assert_eq!(all[2][1], json(r#"{"x":3}"#));
    }

    #[test]
    fn schema_evolution_widens_reorders_and_null_fills_missing_columns() {
        let dir = Scratch::new("evolution");
        let first = dir.file("a.parquet");
        write_groups(
            &first,
            "message m {
                required int32 a;
                optional binary b (STRING);
                optional float f;
                optional int32 d (DECIMAL(5,2));
            }",
            props(true),
            vec![vec![
                leaf(Values::I32(vec![1, i32::MAX])),
                leaf(text(&["x"])).defs(&[1, 0]),
                leaf(Values::F32(vec![1.5, f32::NAN])).defs(&[1, 1]),
                leaf(Values::I32(vec![12_345, -99_999])).defs(&[1, 1]),
            ]],
        );
        let second = dir.file("b.parquet");
        write_groups(
            &second,
            "message m {
                optional binary b (STRING);
                required int64 a;
                optional double f;
                optional int64 d (DECIMAL(10,4));
                optional double c;
            }",
            props(false),
            vec![vec![
                leaf(text(&["y", "z"])).defs(&[1, 1]),
                leaf(Values::I64(vec![5_000_000_000, -3])),
                leaf(Values::F64(vec![2.25, -0.0])).defs(&[1, 1]),
                leaf(Values::I64(vec![1_234_567])).defs(&[1, 0]),
                leaf(Values::F64(vec![0.5])).defs(&[1, 0]),
            ]],
        );
        let table = ParquetTableSource::open("t", vec![first, second]).unwrap();
        let names: Vec<_> = table
            .schema()
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.data_type.clone(), f.nullable))
            .collect();
        assert_eq!(
            names,
            [
                ("a", DataType::Int64, false),
                ("b", DataType::Utf8, true),
                ("f", DataType::Float64, true),
                ("d", DataType::Decimal(10, 4), true),
                ("c", DataType::Float64, true),
            ]
        );
        let rows = render_rows(&scan(&table, None, &[], 4096).unwrap());
        assert_eq!(
            rows,
            [
                [
                    "Int64(1)",
                    "Utf8(\"x\")",
                    "Float64(1.5)",
                    "Decimal128(1234500, 10, 4)",
                    "Null(Float64)",
                ],
                [
                    "Int64(2147483647)",
                    "Null(Utf8)",
                    "Float64(NaN)",
                    "Decimal128(-9999900, 10, 4)",
                    "Null(Float64)",
                ],
                [
                    "Int64(5000000000)",
                    "Utf8(\"y\")",
                    "Float64(2.25)",
                    "Decimal128(1234567, 10, 4)",
                    "Float64(0.5)",
                ],
                [
                    "Int64(-3)",
                    "Utf8(\"z\")",
                    "Float64(-0.0)",
                    "Null(Decimal(10, 4))",
                    "Null(Float64)",
                ],
            ]
        );
        let ids = |ids: &[i64]| {
            ids.iter()
                .map(|&i| ScalarValue::Int64(i))
                .collect::<Vec<_>>()
        };
        for (pred, expected) in [
            (
                Pred::Cmp("a", BinaryOp::Gt, ScalarValue::Int64(2_000_000_000)),
                ids(&[i64::from(i32::MAX), 5_000_000_000]),
            ),
            (
                Pred::Cmp("a", BinaryOp::Lt, ScalarValue::Int64(0)),
                ids(&[-3]),
            ),
            (
                Pred::Cmp("d", BinaryOp::Eq, ScalarValue::Decimal128(1_234_500, 10, 4)),
                ids(&[1]),
            ),
            (
                Pred::Cmp("d", BinaryOp::Lt, ScalarValue::Decimal128(0, 10, 4)),
                ids(&[i64::from(i32::MAX)]),
            ),
            (
                Pred::Cmp("f", BinaryOp::Eq, ScalarValue::Float64(1.5)),
                ids(&[1]),
            ),
            (
                Pred::Cmp("f", BinaryOp::Gt, ScalarValue::Float64(2.0)),
                ids(&[i64::from(i32::MAX), 5_000_000_000]),
            ),
            (
                Pred::Cmp("f", BinaryOp::Eq, ScalarValue::Float64(0.0)),
                ids(&[-3]),
            ),
            (Pred::IsNull("c"), ids(&[1, i64::from(i32::MAX), -3])),
            (Pred::NotNull("c"), ids(&[5_000_000_000])),
            (
                Pred::Cmp("c", BinaryOp::Gt, ScalarValue::Float64(0.0)),
                ids(&[5_000_000_000]),
            ),
            (
                Pred::Cmp("b", BinaryOp::Eq, ScalarValue::Utf8("y".into())),
                ids(&[5_000_000_000]),
            ),
            (Pred::IsNull("b"), ids(&[i64::from(i32::MAX)])),
        ] {
            assert_filter(&table, "a", &pred, &expected);
        }
    }

    #[test]
    fn uuid_binary_and_truncated_text_bounds_keep_matching_rows() {
        let dir = Scratch::new("text-bounds");
        let schema = "message m {
            required int32 id;
            optional fixed_len_byte_array(16) u (UUID);
            optional binary raw;
            optional binary s (STRING);
            required fixed_len_byte_array(3) fx;
        }";
        let fixed = |items: &[[u8; 3]]| {
            Values::Fixed(
                items
                    .iter()
                    .map(|b| FixedLenByteArray::from(b.to_vec()))
                    .collect(),
            )
        };
        let uuid = |first: u8, last: u8| {
            let mut bytes = vec![0; 16];
            bytes[0] = first;
            bytes[15] = last;
            FixedLenByteArray::from(bytes)
        };
        let long = |tail: &str| format!("{}{tail}", "a".repeat(70));
        let raw = |items: &[&[u8]]| {
            Values::Bytes(items.iter().map(|b| ByteArray::from(b.to_vec())).collect())
        };
        for dictionary in [false, true] {
            let path = dir.file(&format!("text-{dictionary}.parquet"));
            write_groups(
                &path,
                schema,
                WriterProperties::builder()
                    .set_dictionary_enabled(dictionary)
                    .set_statistics_enabled(EnabledStatistics::Page)
                    .set_statistics_truncate_length(Some(8))
                    .set_column_index_truncate_length(Some(8))
                    .build(),
                vec![
                    vec![
                        leaf(Values::I32(vec![0, 1])),
                        leaf(Values::Fixed(vec![uuid(0, 1), uuid(0xff, 0xff)])).defs(&[1, 1]),
                        leaf(raw(&[&b""[..], &[0xff_u8, 0x00][..]])).defs(&[1, 1]),
                        leaf(text(&[long("x").as_str(), long("y").as_str()])).defs(&[1, 1]),
                        leaf(fixed(&[[0, 0, 1], [1, 2, 3]])),
                    ],
                    vec![
                        leaf(Values::I32(vec![2, 3])),
                        leaf(Values::Fixed(vec![uuid(0x80, 0)])).defs(&[1, 0]),
                        leaf(raw(&[&[0x80_u8][..]])).defs(&[0, 1]),
                        leaf(text(&[long("z").as_str()])).defs(&[1, 0]),
                        leaf(fixed(&[[0, 0, 0], [255, 255, 255]])),
                    ],
                ],
            );
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            let types: Vec<_> = table
                .schema()
                .fields
                .iter()
                .map(|f| f.data_type.clone())
                .collect();
            assert_eq!(
                types,
                [
                    DataType::Int32,
                    DataType::Utf8,
                    DataType::Binary,
                    DataType::Utf8,
                    DataType::Binary
                ]
            );
            let rows = scan(&table, Some(&[1]), &[], 4096).unwrap();
            assert_eq!(
                rows[1][0],
                ScalarValue::Utf8("ff000000-0000-0000-0000-0000000000ff".into())
            );
            let ids = |ids: &[i32]| {
                ids.iter()
                    .map(|&i| ScalarValue::Int32(i))
                    .collect::<Vec<_>>()
            };
            let utf8 = |s: &str| ScalarValue::Utf8(s.into());
            for (pred, expected) in [
                (
                    Pred::Cmp(
                        "u",
                        BinaryOp::Eq,
                        utf8("00000000-0000-0000-0000-000000000001"),
                    ),
                    ids(&[0]),
                ),
                (
                    Pred::Cmp(
                        "u",
                        BinaryOp::Gt,
                        utf8("80000000-0000-0000-0000-000000000000"),
                    ),
                    ids(&[1]),
                ),
                (
                    Pred::Cmp(
                        "u",
                        BinaryOp::GtEq,
                        utf8("80000000-0000-0000-0000-000000000000"),
                    ),
                    ids(&[1, 2]),
                ),
                (Pred::IsNull("u"), ids(&[3])),
                (
                    Pred::Cmp("raw", BinaryOp::Eq, ScalarValue::Binary(vec![])),
                    ids(&[0]),
                ),
                (
                    Pred::Cmp("raw", BinaryOp::Gt, ScalarValue::Binary(vec![0x7f])),
                    ids(&[1, 3]),
                ),
                (Pred::Cmp("s", BinaryOp::Eq, utf8(&long("y"))), ids(&[1])),
                (Pred::Cmp("s", BinaryOp::Gt, utf8(&long("x"))), ids(&[1, 2])),
                (Pred::Cmp("s", BinaryOp::Eq, utf8(&long("z"))), ids(&[2])),
                (Pred::Cmp("s", BinaryOp::GtEq, utf8("aaaaaaab")), ids(&[])),
                (
                    Pred::Cmp("s", BinaryOp::Lt, utf8("aaaaaaab")),
                    ids(&[0, 1, 2]),
                ),
                (
                    Pred::Cmp("fx", BinaryOp::Eq, ScalarValue::Binary(vec![1, 2, 3])),
                    ids(&[1]),
                ),
                (
                    Pred::Cmp("fx", BinaryOp::Gt, ScalarValue::Binary(vec![0, 0, 1])),
                    ids(&[1, 3]),
                ),
                (
                    Pred::Cmp("fx", BinaryOp::Lt, ScalarValue::Binary(vec![0, 0, 1])),
                    ids(&[2]),
                ),
            ] {
                assert_filter(&table, "id", &pred, &expected);
            }
        }
    }

    #[test]
    fn nested_files_widen_and_null_fill_beside_structures() {
        const EPOCH_DAY: u32 = 2_440_588;
        let dir = Scratch::new("nested-evolution");
        let first = dir.file("a.parquet");
        write_groups(
            &first,
            "message m {
                required int32 a;
                optional group s { optional int32 x; }
                optional int96 t;
                optional int32 d (DECIMAL(5,2));
            }",
            props(true),
            vec![vec![
                leaf(Values::I32(vec![1, 7])),
                leaf(Values::I32(vec![1])).defs(&[2, 0]),
                leaf(Values::I96(vec![int96(EPOCH_DAY, 1_000)])).defs(&[1, 0]),
                leaf(Values::I32(vec![12_345, -1])).defs(&[1, 1]),
            ]],
        );
        let second = dir.file("b.parquet");
        write_groups(
            &second,
            "message m {
                optional double c;
                required int64 a;
                optional int64 d (DECIMAL(10,4));
                optional int96 t;
                optional group s { optional int32 x; }
            }",
            props(false),
            vec![vec![
                leaf(Values::F64(vec![0.5])).defs(&[1, 0]),
                leaf(Values::I64(vec![5_000_000_000, -3])),
                leaf(Values::I64(vec![1])).defs(&[1, 0]),
                leaf(Values::I96(vec![
                    int96(EPOCH_DAY - 1, 86_399_999_999_000),
                    int96(EPOCH_DAY, 0),
                ]))
                .defs(&[1, 1]),
                leaf(Values::I32(vec![2, 3])).defs(&[2, 2]),
            ]],
        );
        let table = ParquetTableSource::open("t", vec![first, second]).unwrap();
        let types: Vec<_> = table
            .schema()
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.data_type.clone()))
            .collect();
        assert_eq!(
            types,
            [
                ("a", DataType::Int64),
                ("s", DataType::Variant),
                ("t", DataType::TimestampMicros),
                ("d", DataType::Decimal(10, 4)),
                ("c", DataType::Float64),
            ]
        );
        let expected = vec![
            vec![
                "Int64(1)".to_string(),
                json(r#"{"x":1}"#),
                "TimestampMicros(1)".to_string(),
                "Decimal128(1234500, 10, 4)".to_string(),
                "Null(Float64)".to_string(),
            ],
            vec![
                "Int64(7)".to_string(),
                "Null(Variant)".to_string(),
                "Null(TimestampMicros)".to_string(),
                "Decimal128(-100, 10, 4)".to_string(),
                "Null(Float64)".to_string(),
            ],
            vec![
                "Int64(5000000000)".to_string(),
                json(r#"{"x":2}"#),
                "TimestampMicros(-1)".to_string(),
                "Decimal128(1, 10, 4)".to_string(),
                "Float64(0.5)".to_string(),
            ],
            vec![
                "Int64(-3)".to_string(),
                json(r#"{"x":3}"#),
                "TimestampMicros(0)".to_string(),
                "Null(Decimal(10, 4))".to_string(),
                "Null(Float64)".to_string(),
            ],
        ];
        for morsel_rows in [1, 4096] {
            assert_eq!(
                render_rows(&scan(&table, None, &[], morsel_rows).unwrap()),
                expected
            );
        }
        let ids = |ids: &[i64]| {
            ids.iter()
                .map(|&i| ScalarValue::Int64(i))
                .collect::<Vec<_>>()
        };
        let ts = ScalarValue::TimestampMicros;
        for (pred, expected) in [
            (
                Pred::Cmp("a", BinaryOp::Gt, ScalarValue::Int64(4)),
                ids(&[7, 5_000_000_000]),
            ),
            (
                Pred::Cmp("t", BinaryOp::Lt, ts(1)),
                ids(&[5_000_000_000, -3]),
            ),
            (Pred::Cmp("t", BinaryOp::Eq, ts(1)), ids(&[1])),
            (
                Pred::Cmp("d", BinaryOp::Lt, ScalarValue::Decimal128(0, 10, 4)),
                ids(&[7]),
            ),
            (
                Pred::Cmp("d", BinaryOp::Eq, ScalarValue::Decimal128(1_234_500, 10, 4)),
                ids(&[1]),
            ),
            (Pred::IsNull("c"), ids(&[1, 7, -3])),
            (
                Pred::Cmp("c", BinaryOp::GtEq, ScalarValue::Float64(0.5)),
                ids(&[5_000_000_000]),
            ),
            (Pred::IsNull("s"), ids(&[7])),
        ] {
            assert_filter(&table, "a", &pred, &expected);
        }
        // Filters on scalar roots still run when the structure is projected beside them.
        let rows = scan(
            &table,
            Some(&[1, 3]),
            &[cmp("d", BinaryOp::Gt, ScalarValue::Decimal128(0, 10, 4))],
            4096,
        )
        .unwrap();
        let kept: Vec<_> = render_rows(&rows)
            .into_iter()
            .filter(|row| row[1] != "Decimal128(-100, 10, 4)" && !row[1].starts_with("Null"))
            .collect();
        assert_eq!(
            kept,
            [
                [json(r#"{"x":1}"#), "Decimal128(1234500, 10, 4)".to_string()],
                [json(r#"{"x":2}"#), "Decimal128(1, 10, 4)".to_string()],
            ]
        );
    }

    #[test]
    fn malformed_footers_return_errors() {
        let dir = Scratch::new("footers");
        let valid = dir.file("valid.parquet");
        write_groups(
            &valid,
            "message m { required int32 v; optional binary s (STRING); }",
            props(true),
            vec![vec![
                leaf(Values::I32(vec![1, 2, 3])),
                leaf(text(&["a", "b"])).defs(&[1, 0, 1]),
            ]],
        );
        let good = fs::read(&valid).unwrap();
        assert_eq!(
            ParquetTableSource::open("t", vec![valid.clone()])
                .unwrap()
                .schema()
                .len(),
            2
        );
        let n = good.len();
        let footer_len = u32::from_le_bytes(good[n - 8..n - 4].try_into().unwrap()) as usize;
        let with_len = |len: u32| {
            let mut bytes = good.clone();
            bytes[n - 8..n - 4].copy_from_slice(&len.to_le_bytes());
            bytes
        };
        let mut bad_magic = good.clone();
        bad_magic[n - 1] = b'X';
        let mut encrypted_magic = good.clone();
        encrypted_magic[n - 4..].copy_from_slice(b"PARE");
        let mut garbage_footer = good.clone();
        for byte in &mut garbage_footer[n - 8 - footer_len..n - 8] {
            *byte = 0xff;
        }
        let mut zero_footer = good.clone();
        for byte in &mut zero_footer[n - 8 - footer_len..n - 8] {
            *byte = 0;
        }
        let mut half_footer = good.clone();
        half_footer.drain(n - 8 - footer_len / 2..n - 8);
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("empty", vec![]),
            ("magic only", b"PAR1".to_vec()),
            ("two magics", b"PAR1PAR1".to_vec()),
            ("seven bytes", b"PAR1PAR".to_vec()),
            ("bad trailing magic", bad_magic),
            ("encrypted footer magic", encrypted_magic),
            ("footer longer than file", with_len(n as u32)),
            ("footer length u32 max", with_len(u32::MAX)),
            ("footer length zero", with_len(0)),
            ("footer length one", with_len(1)),
            ("garbage thrift", garbage_footer),
            ("zeroed thrift", zero_footer),
            ("truncated thrift", half_footer),
            ("truncated file", good[..n / 2].to_vec()),
            ("missing trailing magic", good[..n - 4].to_vec()),
        ];
        for (name, bytes) in cases {
            let path = dir.file(&format!("{}.parquet", name.replace(' ', "-")));
            fs::write(&path, &bytes).unwrap();
            assert!(
                goose_io::read_parquet_schema(&path).is_err(),
                "{name}: schema read accepted a malformed footer"
            );
            match ParquetTableSource::open("t", vec![path]) {
                Err(_) => {}
                Ok(table) => panic!(
                    "{name}: opened a malformed file with {} columns",
                    table.schema().len()
                ),
            }
        }

        // A valid footer whose column chunk extends past the end of the file.
        let metadata = write_groups(
            &valid,
            "message m { required int32 v; optional binary s (STRING); }",
            props(false),
            vec![vec![
                leaf(Values::I32(vec![1, 2, 3])),
                leaf(text(&["a", "b"])).defs(&[1, 0, 1]),
            ]],
        );
        rewrite_footer(&valid, metadata, &[], None, |_, col, _, chunk| {
            if col == 1 {
                chunk
                    .set_total_compressed_size(1 << 30)
                    .set_total_uncompressed_size(1 << 30)
            } else {
                chunk
            }
        });
        if let Ok(table) = ParquetTableSource::open("t", vec![valid]) {
            assert!(scan(&table, None, &[], 4096).is_err());
            assert!(scan(&table, Some(&[1]), &[], 4096).is_err());
        }
    }

    fn varint(out: &mut Vec<u8>, value: i32) {
        let mut v = ((value << 1) ^ (value >> 31)) as u32;
        loop {
            let byte = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                out.push(byte);
                break;
            }
            out.push(byte | 0x80);
        }
    }

    /// Compact-protocol i32 fields with consecutive ids starting at 1.
    fn i32_fields(out: &mut Vec<u8>, values: &[i32]) {
        for &value in values {
            out.push((1 << 4) | 5);
            varint(out, value);
        }
    }

    /// A v1 data page header (`sub == 5`) or dictionary page header (`sub == 7`) followed by the
    /// payload.
    fn page(
        page_type: i32,
        uncompressed: i32,
        compressed: i32,
        sub: u8,
        fields: &[i32],
        payload: &[u8],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        i32_fields(&mut out, &[page_type, uncompressed, compressed]);
        out.push(((sub - 3) << 4) | 12);
        i32_fields(&mut out, fields);
        out.push(0);
        out.push(0);
        out.extend_from_slice(payload);
        out
    }

    /// A column chunk and the offset of its first data page when a dictionary page precedes it.
    type Chunk = (Vec<u8>, Option<usize>);
    /// Case name, codec, chunk, and the decoded values of a valid chunk.
    type PageCase = (&'static str, Compression, Chunk, Option<[i32; 4]>);
    /// Mode name, projection and filters of one scan.
    type ScanMode<'a> = (&'static str, Option<&'a [usize]>, &'a [Expr]);

    const PLAIN: i32 = 0;
    const RLE: i32 = 3;
    const RLE_DICTIONARY: i32 = 8;

    fn data_page(num_values: i32, encoding: i32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len() as i32;
        page(0, len, len, 5, &[num_values, encoding, RLE, RLE], payload)
    }

    fn dict_page(num_values: i32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len() as i32;
        page(2, len, len, 7, &[num_values, PLAIN], payload)
    }

    fn le_i32(values: &[i32]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_le_bytes()).collect()
    }

    #[test]
    fn malformed_pages_return_errors_without_panicking() {
        let dir = Scratch::new("pages");
        let schema = "message m { required int32 v; }";
        let dict = dict_page(2, &le_i32(&[10, 20]));
        let with_dict = |data: Vec<u8>| -> Chunk {
            let mut chunk = dict.clone();
            let offset = chunk.len();
            chunk.extend(data);
            (chunk, Some(offset))
        };
        let plain = |data: Vec<u8>| -> Chunk { (data, None) };
        let snappy = |payload: &[u8]| snap::raw::Encoder::new().compress_vec(payload).unwrap();
        let rows = le_i32(&[1, 2, 3, 4]);
        let compressed = snappy(&rows);
        let compressed_len = compressed.len() as i32;

        // (name, codec, chunk with the data page offset, expected rows when valid)
        let cases: Vec<PageCase> = vec![
            (
                "valid plain",
                Compression::UNCOMPRESSED,
                plain(data_page(4, PLAIN, &rows)),
                Some([1, 2, 3, 4]),
            ),
            (
                "valid dictionary",
                Compression::UNCOMPRESSED,
                with_dict(data_page(4, RLE_DICTIONARY, &[2, 0x03, 0x14, 0x00])),
                Some([10, 20, 20, 10]),
            ),
            (
                "valid snappy",
                Compression::SNAPPY,
                plain(page(
                    0,
                    16,
                    compressed_len,
                    5,
                    &[4, PLAIN, RLE, RLE],
                    &compressed,
                )),
                Some([1, 2, 3, 4]),
            ),
            (
                "dictionary index out of range",
                Compression::UNCOMPRESSED,
                with_dict(data_page(4, RLE_DICTIONARY, &[2, 0x03, 0x74, 0x00])),
                None,
            ),
            (
                "dictionary bit width 40",
                Compression::UNCOMPRESSED,
                with_dict(data_page(4, RLE_DICTIONARY, &[40, 0x03, 0x14, 0x00])),
                None,
            ),
            (
                "dictionary bit width 33",
                Compression::UNCOMPRESSED,
                with_dict(data_page(4, RLE_DICTIONARY, &[33, 0x08, 1, 0, 0, 0, 0])),
                None,
            ),
            (
                "empty dictionary",
                Compression::UNCOMPRESSED,
                {
                    let mut chunk = dict_page(0, &[]);
                    let offset = chunk.len();
                    chunk.extend(data_page(4, RLE_DICTIONARY, &[1, 0x08, 0]));
                    (chunk, Some(offset))
                },
                None,
            ),
            (
                "dictionary claims i32::MAX values",
                Compression::UNCOMPRESSED,
                {
                    let mut chunk = page(2, 8, 8, 7, &[i32::MAX, PLAIN], &le_i32(&[10, 20]));
                    let offset = chunk.len();
                    chunk.extend(data_page(4, RLE_DICTIONARY, &[2, 0x03, 0x14, 0x00]));
                    (chunk, Some(offset))
                },
                None,
            ),
            (
                "compressed size i32::MAX",
                Compression::UNCOMPRESSED,
                plain(page(0, 16, i32::MAX, 5, &[4, PLAIN, RLE, RLE], &rows)),
                None,
            ),
            (
                "uncompressed size i32::MAX",
                Compression::UNCOMPRESSED,
                plain(page(0, i32::MAX, 16, 5, &[4, PLAIN, RLE, RLE], &rows)),
                None,
            ),
            (
                "snappy uncompressed size i32::MAX",
                Compression::SNAPPY,
                plain(page(
                    0,
                    i32::MAX,
                    compressed_len,
                    5,
                    &[4, PLAIN, RLE, RLE],
                    &compressed,
                )),
                None,
            ),
            (
                "snappy body shorter than its header",
                Compression::SNAPPY,
                plain(page(0, 16, 2, 5, &[4, PLAIN, RLE, RLE], &compressed[..2])),
                None,
            ),
            (
                "negative compressed size",
                Compression::UNCOMPRESSED,
                plain(page(0, 16, -16, 5, &[4, PLAIN, RLE, RLE], &rows)),
                None,
            ),
            (
                "negative value count",
                Compression::UNCOMPRESSED,
                plain(data_page(-1, PLAIN, &rows)),
                None,
            ),
            (
                "page values exceed the row group",
                Compression::UNCOMPRESSED,
                plain(data_page(1_000, PLAIN, &rows)),
                None,
            ),
            (
                "page values fall short of the row group",
                Compression::UNCOMPRESSED,
                plain(data_page(2, PLAIN, &rows[..8])),
                None,
            ),
            (
                "plain payload shorter than its values",
                Compression::UNCOMPRESSED,
                plain(data_page(4, PLAIN, &rows[..12])),
                None,
            ),
            (
                "row group claims more rows than its pages",
                Compression::UNCOMPRESSED,
                plain(data_page(4, PLAIN, &rows)),
                None,
            ),
            (
                "row group claims fewer rows than its pages",
                Compression::UNCOMPRESSED,
                plain(data_page(4, PLAIN, &rows)),
                None,
            ),
            (
                "truncated page header",
                Compression::UNCOMPRESSED,
                plain(data_page(4, PLAIN, &rows)[..5].to_vec()),
                None,
            ),
        ];
        for (name, codec, (chunk, data_offset), expected) in cases {
            let path = dir.file(&format!("{}.parquet", name.replace([' ', ':'], "-")));
            let metadata = write_groups(
                &path,
                schema,
                WriterProperties::builder()
                    .set_dictionary_enabled(false)
                    .set_statistics_enabled(EnabledStatistics::None)
                    .set_offset_index_disabled(true)
                    .build(),
                vec![vec![leaf(Values::I32(vec![1, 2, 3, 4]))]],
            );
            let len = chunk.len() as i64;
            let row_count = match name {
                "row group claims more rows than its pages" => Some(6),
                "row group claims fewer rows than its pages" => Some(3),
                _ => None,
            };
            rewrite_footer(&path, metadata, &chunk, row_count, |_, _, at, builder| {
                let at = at as i64;
                builder
                    .set_compression(codec)
                    .set_encodings(vec![
                        Encoding::PLAIN,
                        Encoding::RLE,
                        Encoding::RLE_DICTIONARY,
                    ])
                    .clear_page_encoding_stats()
                    .clear_statistics()
                    .set_dictionary_page_offset(data_offset.map(|_| at))
                    .set_data_page_offset(at + data_offset.unwrap_or(0) as i64)
                    .set_total_compressed_size(len)
                    .set_total_uncompressed_size(len)
                    .set_num_values(row_count.unwrap_or(4))
                    .set_offset_index_offset(None)
                    .set_offset_index_length(None)
                    .set_column_index_offset(None)
                    .set_column_index_length(None)
                    .set_bloom_filter_offset(None)
                    .set_bloom_filter_length(None)
            });
            let table = ParquetTableSource::open("t", vec![path]).unwrap();
            // The dictionary [10, 20] holds one passing and one failing value, so the
            // filter must read the page's dictionary indices.
            let filter = cmp("v", BinaryOp::Lt, ScalarValue::Int32(15));
            let modes: [ScanMode<'_>; 3] = [
                ("projected", Some(&[0]), &[]),
                ("filtered count", Some(&[]), std::slice::from_ref(&filter)),
                (
                    "filtered projection",
                    Some(&[0]),
                    std::slice::from_ref(&filter),
                ),
            ];
            for (mode, projection, filters) in modes {
                for morsel_rows in [4, 3] {
                    let result = scan(&table, projection, filters, morsel_rows);
                    match expected {
                        Some(values) => {
                            let rows = result.unwrap_or_else(|e| panic!("{name} ({mode}): {e:?}"));
                            let want: Vec<_> = values
                                .into_iter()
                                .filter(|&v| filters.is_empty() || v < 15)
                                .map(ScalarValue::Int32)
                                .collect();
                            assert_eq!(rows.len(), want.len(), "{name} ({mode})");
                            if projection.is_some_and(|p| !p.is_empty()) {
                                let got: Vec<_> = rows.iter().map(|row| row[0].clone()).collect();
                                assert_eq!(got, want, "{name} ({mode})");
                            }
                        }
                        // An empty dictionary rejects every value, which decides the filter
                        // without the page's indices, as row-group statistics may.
                        None if name == "empty dictionary" && !filters.is_empty() => {
                            assert!(result.is_err() || result.is_ok_and(|rows| rows.is_empty()));
                        }
                        None => assert!(
                            result.is_err(),
                            "{name} ({mode}, {morsel_rows}-row morsels) returned {:?}",
                            result.ok().map(|rows| render_rows(&rows))
                        ),
                    }
                }
            }
        }
    }

    #[test]
    fn writer_round_trips_extreme_values() {
        let dir = Scratch::new("writer");
        let path = dir.file("extremes.parquet");
        let max38 = 10i128.pow(38) - 1;
        let columns: Vec<(&str, DataType, Vec<ScalarValue>)> = vec![
            (
                "u64",
                DataType::UInt64,
                vec![
                    ScalarValue::UInt64(u64::MAX),
                    ScalarValue::UInt64(1 << 63),
                    ScalarValue::UInt64(0),
                    ScalarValue::Null(DataType::UInt64),
                ],
            ),
            (
                "i8",
                DataType::Int8,
                vec![
                    ScalarValue::Int8(i8::MIN),
                    ScalarValue::Int8(i8::MAX),
                    ScalarValue::Null(DataType::Int8),
                    ScalarValue::Int8(0),
                ],
            ),
            (
                "f",
                DataType::Float64,
                vec![
                    ScalarValue::Float64(f64::NAN),
                    ScalarValue::Float64(-0.0),
                    ScalarValue::Float64(f64::NEG_INFINITY),
                    ScalarValue::Float64(f64::INFINITY),
                ],
            ),
            (
                "dec",
                DataType::Decimal(38, 0),
                vec![
                    ScalarValue::Decimal128(max38, 38, 0),
                    ScalarValue::Decimal128(-max38, 38, 0),
                    ScalarValue::Null(DataType::Decimal(38, 0)),
                    ScalarValue::Decimal128(0, 38, 0),
                ],
            ),
            (
                "bin",
                DataType::Binary,
                vec![
                    ScalarValue::Binary(vec![]),
                    ScalarValue::Null(DataType::Binary),
                    ScalarValue::Binary(vec![0, 255]),
                    ScalarValue::Binary(vec![0]),
                ],
            ),
            (
                "txt",
                DataType::Utf8,
                vec![
                    ScalarValue::Utf8(String::new()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("\u{1F986}".into()),
                    ScalarValue::Utf8("a\0b".into()),
                ],
            ),
            (
                "day",
                DataType::Date32,
                vec![
                    ScalarValue::Date32(-719_162),
                    ScalarValue::Date32(0),
                    ScalarValue::Null(DataType::Date32),
                    ScalarValue::Date32(2_932_896),
                ],
            ),
            (
                "ts",
                DataType::TimestampMicros,
                vec![
                    ScalarValue::TimestampMicros(i64::MIN),
                    ScalarValue::TimestampMicros(i64::MAX),
                    ScalarValue::TimestampMicros(-1),
                    ScalarValue::Null(DataType::TimestampMicros),
                ],
            ),
        ];
        let schema = Schema::new(
            columns
                .iter()
                .map(|(name, dt, _)| Field::new(*name, dt.clone(), true))
                .collect(),
        );
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            columns
                .iter()
                .map(|(_, dt, values)| Vector::from_scalars(dt, values).unwrap())
                .collect(),
        )
        .unwrap();
        goose_io::write_parquet_file(&path, &schema, &[batch], 2).unwrap();
        let table = ParquetTableSource::open("t", vec![path]).unwrap();
        let types: Vec<_> = table
            .schema()
            .fields
            .iter()
            .map(|f| (f.name.clone(), f.data_type.clone()))
            .collect();
        let declared: Vec<_> = schema
            .fields
            .iter()
            .map(|f| (f.name.clone(), f.data_type.clone()))
            .collect();
        assert_eq!(types, declared);
        let rows = render_rows(&scan(&table, None, &[], 4096).unwrap());
        for (c, (name, _, values)) in columns.iter().enumerate() {
            let got: Vec<_> = rows.iter().map(|row| row[c].clone()).collect();
            let want: Vec<_> = values.iter().map(render).collect();
            assert_eq!(got, want, "{name}");
        }
        let u64s = |values: &[u64]| {
            values
                .iter()
                .map(|&v| ScalarValue::UInt64(v))
                .collect::<Vec<_>>()
        };
        for (pred, expected) in [
            (
                Pred::Cmp("u64", BinaryOp::Gt, ScalarValue::UInt64(i64::MAX as u64)),
                u64s(&[u64::MAX, 1 << 63]),
            ),
            (
                Pred::Cmp("u64", BinaryOp::Lt, ScalarValue::UInt64(1)),
                u64s(&[0]),
            ),
            (
                Pred::Cmp("f", BinaryOp::Eq, ScalarValue::Float64(0.0)),
                u64s(&[1 << 63]),
            ),
            (
                Pred::Cmp("dec", BinaryOp::Lt, ScalarValue::Decimal128(0, 38, 0)),
                u64s(&[1 << 63]),
            ),
            (
                Pred::Cmp("bin", BinaryOp::Eq, ScalarValue::Binary(vec![])),
                u64s(&[u64::MAX]),
            ),
            (
                Pred::Cmp("txt", BinaryOp::Eq, ScalarValue::Utf8(String::new())),
                u64s(&[u64::MAX]),
            ),
            (
                Pred::Cmp("ts", BinaryOp::Lt, ScalarValue::TimestampMicros(0)),
                u64s(&[u64::MAX, 0]),
            ),
        ] {
            assert_filter(&table, "u64", &pred, &expected);
        }
    }
}

mod text_files {
    //! CSV, TSV, JSON and NDJSON: framing, quoting, encodings, numeric inference,
    //! deep nesting and sink round trips.

    //! Adversarial CSV/TSV/JSONL inputs and text sink round trips. Every scan is
    //! repeated through planned stripes, the single-driver cursor and concurrent
    //! positional framing so a record split at any byte is seen exactly once.

    use std::io::Write;
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::Arc;

    use goose_io::IoError;
    use goose_io::IoMorsel;
    use goose_io::TableSource;
    use goose_io::TextFormat;
    use goose_io::TextScanOptions;
    use goose_io::TextTableSource;
    use goose_io::credentials::StorageCredentials;
    use goose_io::glob_hive::ExpandedFile;
    use goose_io::new_run_id;
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_lakehouse::DriverSinkWriter;
    use goose_lakehouse::SinkConfig;
    use goose_lakehouse::SinkFormat;
    use goose_lakehouse::commit_sink;
    use goose_lakehouse::staging_dir_for;
    use goose_vector::RowVector;
    use goose_vector::ScanMorsels;
    use goose_vector::Vector;

    use crate::common::TestDir;

    type Rows = Vec<Vec<ScalarValue>>;

    /// Scratch directory that names each written input uniquely.
    struct TextInputs(TestDir, std::cell::Cell<usize>);

    impl TextInputs {
        fn new() -> Self {
            Self(TestDir::new("text-edges"), Default::default())
        }

        /// Every input gets a fresh path, so no cached schema sample can describe older bytes.
        fn write(&self, name: &str, bytes: &[u8]) -> PathBuf {
            let path = self
                .0
                .join(format!("{}_{name}", self.1.replace(self.1.get() + 1)));
            std::fs::write(&path, bytes).unwrap();
            path
        }
    }

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(bytes).unwrap();
        encoder.finish().unwrap()
    }

    fn open(
        path: &Path,
        format: TextFormat,
        options: TextScanOptions,
        stripe_bytes: u64,
    ) -> exn::Result<TextTableSource, IoError> {
        TextTableSource::open_expanded_with_options(
            "t",
            vec![ExpandedFile {
                uri: path.to_string_lossy().into_owned(),
                scan_root: None,
            }],
            Some(format),
            options,
            StorageCredentials::default(),
            stripe_bytes,
        )
    }

    fn collect(
        source: &TextTableSource,
        morsel: &IoMorsel,
        rows: &mut Rows,
    ) -> exn::Result<(), IoError> {
        for batch in source.read_morsel(morsel, 7)? {
            rows.extend((0..batch.num_rows).map(|row| batch.get_row(row)));
        }
        Ok(())
    }

    /// Planned byte stripes, one cursor driver, and four interleaved cursor drivers.
    fn scan_modes(source: &TextTableSource) -> Vec<exn::Result<Rows, IoError>> {
        let planned = || {
            let mut rows = Rows::new();
            for morsel in source
                .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))?
                .0
            {
                collect(source, &morsel, &mut rows)?;
            }
            Ok(rows)
        };
        let cursor = |drivers: usize| -> exn::Result<Rows, IoError> {
            let mut rows = Rows::new();
            match source
                .plan_local_morsels(
                    goose_vector::ScanPlanRequest::new(None, &[], 64).with_drivers(drivers),
                )?
                .0
            {
                ScanMorsels::Fixed(morsels) => {
                    for morsel in morsels {
                        collect(source, &morsel, &mut rows)?;
                    }
                }
                ScanMorsels::Deferred(cursor) => {
                    let mut turn = 0;
                    while let Some((morsel, _)) = cursor.next(turn % drivers, 4096, &|| false)? {
                        collect(source, &morsel, &mut rows)?;
                        turn += 1;
                    }
                }
            }
            Ok(rows)
        };
        vec![planned(), cursor(1), cursor(4)]
    }

    /// Reorders scanned columns by name: JSON schemas list keys in sorted order.
    fn scan_named(source: &TextTableSource, order: &[&str]) -> Vec<exn::Result<Rows, IoError>> {
        let indices = order
            .iter()
            .map(|name| source.schema().index_of(name).unwrap())
            .collect::<Vec<_>>();
        scan_modes(source)
            .into_iter()
            .map(|result| {
                result.map(|rows| {
                    rows.into_iter()
                        .map(|row| indices.iter().map(|&i| row[i].clone()).collect())
                        .collect()
                })
            })
            .collect()
    }

    fn expect_named_rows(source: &TextTableSource, order: &[&str], expected: &Rows, context: &str) {
        for (mode, result) in scan_named(source, order).into_iter().enumerate() {
            let rows = result.unwrap_or_else(|e| panic!("{context} mode {mode}: {e:?}"));
            assert_eq!(
                rows.len(),
                expected.len(),
                "{context} mode {mode}: {rows:?}"
            );
            for (index, (actual, wanted)) in rows.iter().zip(expected).enumerate() {
                assert_eq!(actual, wanted, "{context} mode {mode} row {index}");
            }
        }
    }

    fn expect_rows(source: &TextTableSource, expected: &Rows, context: &str) {
        let names = names(source);
        let order = names.iter().map(String::as_str).collect::<Vec<_>>();
        expect_named_rows(source, &order, expected, context);
    }

    fn expect_corruption(source: &TextTableSource, context: &str) {
        for (mode, result) in scan_modes(source).into_iter().enumerate() {
            match result {
                Ok(rows) => panic!("{context} mode {mode}: expected an error, read {rows:?}"),
                Err(error) => assert_eq!(
                    error.code,
                    ErrorCode::DataCorruption,
                    "{context}: {error:?}"
                ),
            }
        }
    }

    fn names(source: &TextTableSource) -> Vec<String> {
        source
            .schema()
            .fields
            .iter()
            .map(|f| f.name.clone())
            .collect()
    }

    fn types(source: &TextTableSource) -> Vec<DataType> {
        source
            .schema()
            .fields
            .iter()
            .map(|f| f.data_type.clone())
            .collect()
    }

    fn int(v: i64) -> ScalarValue {
        ScalarValue::Int64(v)
    }

    fn text(v: &str) -> ScalarValue {
        ScalarValue::Utf8(v.into())
    }

    fn null(dt: DataType) -> ScalarValue {
        ScalarValue::Null(dt)
    }

    fn csv_options(f: impl FnOnce(&mut TextScanOptions)) -> TextScanOptions {
        let mut options = TextScanOptions::default();
        f(&mut options);
        options
    }

    #[test]
    fn csv_line_endings_bom_and_multiline_quotes_survive_every_split() {
        let dir = TextInputs::new();
        for terminator in ["\n", "\r\n", "\r"] {
            let mut body = String::new();
            let mut expected = Rows::new();
            for id in 0..36i64 {
                let (cell, value) = match id {
                    _ if id % 11 == 0 => {
                        let value = format!("x{terminator}y \"q\" ,z{id}");
                        (format!("\"{}\"", value.replace('"', "\"\"")), text(&value))
                    }
                    _ if id % 7 == 0 => {
                        let value = format!("東京é🦆{id}");
                        (value.clone(), text(&value))
                    }
                    _ if id % 5 == 0 => (String::new(), null(DataType::Utf8)),
                    _ => (format!("n{id}"), text(&format!("n{id}"))),
                };
                if id > 0 {
                    body.push_str(terminator);
                }
                body.push_str(&format!("{id},{cell}"));
                expected.push(vec![int(id), value]);
            }
            for trailer in [String::new(), terminator.to_owned(), terminator.repeat(3)] {
                for bom in ["", "\u{feff}"] {
                    let content = format!("{bom}id,name{terminator}{body}{trailer}");
                    let context =
                        format!("terminator {terminator:?} trailer {trailer:?} bom {bom:?}");
                    let plain = dir.write("lines.csv", content.as_bytes());
                    let packed = dir.write("lines.csv.gz", &gzip(content.as_bytes()));
                    for (path, stripes) in
                        [(&plain, &[1, 7, 1 << 20][..]), (&packed, &[1, 1 << 20])]
                    {
                        for &stripe in stripes {
                            let source =
                                open(path, TextFormat::Csv, TextScanOptions::default(), stripe)
                                    .unwrap();
                            assert_eq!(names(&source), ["id", "name"], "{context}");
                            assert_eq!(types(&source), [DataType::Int64, DataType::Utf8]);
                            expect_rows(&source, &expected, &format!("{context} stripe {stripe}"));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn degenerate_text_inputs_fail_cleanly_or_yield_no_rows() {
        let dir = TextInputs::new();
        for (name, bytes) in [
            ("empty.csv", &b""[..]),
            ("bom.csv", b"\xef\xbb\xbf"),
            ("empty.jsonl", b""),
            ("blank.jsonl", b"\n \r\n\t\n"),
            ("bom.jsonl", b"\xef\xbb\xbf"),
            ("empty.json", b""),
            ("empty_array.json", b"[]"),
        ] {
            let path = dir.write(name, bytes);
            let format = if name.ends_with(".csv") {
                TextFormat::Csv
            } else {
                TextFormat::Jsonl
            };
            let error = match open(&path, format, TextScanOptions::default(), 4) {
                Ok(source) => panic!("{name}: inferred {:?}", source.schema()),
                Err(error) => error,
            };
            assert_eq!(error.code, ErrorCode::DataCorruption, "{name}: {error:?}");
        }
        for (index, header) in [
            "id,name",
            "id,name\n",
            "id,name\r\n\r\n",
            "\u{feff}id,name",
            "\u{feff}id,name\r",
            "\u{feff}\"id\",\"name\"\n\n",
        ]
        .into_iter()
        .enumerate()
        {
            let path = dir.write(&format!("header{index}.csv"), header.as_bytes());
            for stripe in [1, 3, 1 << 20] {
                let source =
                    open(&path, TextFormat::Csv, TextScanOptions::default(), stripe).unwrap();
                assert_eq!(names(&source), ["id", "name"], "{header:?}");
                expect_rows(&source, &Rows::new(), header);
            }
        }
        // A headerless BOM file still types its first value, and JSON keys lose the BOM.
        let path = dir.write("headerless.csv", "\u{feff}1,2\n3,4".as_bytes());
        let options = csv_options(|o| o.has_header = Some(false));
        let source = open(&path, TextFormat::Csv, options, 2).unwrap();
        assert_eq!(types(&source), [DataType::Int64, DataType::Int64]);
        expect_rows(
            &source,
            &vec![vec![int(1), int(2)], vec![int(3), int(4)]],
            "headerless BOM",
        );
        for (name, body) in [
            ("bom.ndjson", "\u{feff}{\"a\":1}\r\n{\"a\":2}"),
            ("bom.json", "\u{feff}[{\"a\":1},\n{\"a\":2}]\n"),
        ] {
            let path = dir.write(name, body.as_bytes());
            let source = open(&path, TextFormat::Jsonl, TextScanOptions::default(), 3).unwrap();
            assert_eq!(names(&source), ["a"], "{name}");
            expect_rows(&source, &vec![vec![int(1)], vec![int(2)]], name);
        }
    }

    #[test]
    fn invalid_utf8_is_reported_or_skipped_never_replaced() {
        let dir = TextInputs::new();
        let cases: [(&str, TextFormat, &[u8]); 4] = [
            ("plain.csv", TextFormat::Csv, b"id,name\n1,ok\n2,\xff\xfe\n3,fine\n"),
            (
                "quoted.csv",
                TextFormat::Csv,
                b"id,name\n1,ok\n2,\"a\xc3\"\n3,fine\n",
            ),
            (
                "lines.jsonl",
                TextFormat::Jsonl,
                b"{\"id\":1,\"name\":\"ok\"}\n{\"id\":2,\"name\":\"\xed\xa0\x80\"}\n{\"id\":3,\"name\":\"fine\"}\n",
            ),
            (
                "doc.json",
                TextFormat::Jsonl,
                b"[{\"id\":1,\"name\":\"ok\"},{\"id\":2,\"name\":\"\xc0\xaf\"},{\"id\":3,\"name\":\"fine\"}]",
            ),
        ];
        for (name, format, bytes) in cases {
            let path = dir.write(name, bytes);
            // The whole file is sampled: the schema cannot be inferred from invalid text.
            if let Ok(source) = open(&path, format, TextScanOptions::default(), 4) {
                expect_corruption(&source, name);
            }
            // Sampling only the first record defers the failure to the scan.
            let one = csv_options(|o| o.sample_size = 1);
            let source = open(&path, format, one, 4).unwrap();
            expect_corruption(&source, name);
            for sample_size in [1, 100] {
                let skip = csv_options(|o| {
                    o.ignore_errors = true;
                    o.sample_size = sample_size;
                });
                let source = open(&path, format, skip, 4).unwrap();
                expect_named_rows(
                    &source,
                    &["id", "name"],
                    &vec![vec![int(1), text("ok")], vec![int(3), text("fine")]],
                    name,
                );
            }
        }
    }

    #[test]
    fn csv_quotes_distinguish_empty_strings_from_nulls_and_reject_ragged_rows() {
        let dir = TextInputs::new();
        let body = "id,txt,num\n\
            1,\"a \"\"quoted\"\" word\",10\n\
            2,\"comma, inside\",\n\
            3,\"multi\r\nline\",30\n\
            4,\"\",40\n\
            5,,50\n\
            6,\"NULL\",60\n\
            7,NULL,70\n\
            8,  spaced  ,80\n\
            9,\"\"\"\",\"\"\n";
        let path = dir.write("quotes.csv", body.as_bytes());
        let expected = vec![
            vec![int(1), text("a \"quoted\" word"), text("10")],
            vec![int(2), text("comma, inside"), null(DataType::Utf8)],
            vec![int(3), text("multi\r\nline"), text("30")],
            vec![int(4), text(""), text("40")],
            vec![int(5), null(DataType::Utf8), text("50")],
            vec![int(6), text("NULL"), text("60")],
            vec![int(7), null(DataType::Utf8), text("70")],
            vec![int(8), text("  spaced  "), text("80")],
            vec![int(9), text("\""), text("")],
        ];
        let packed = dir.write("quotes.csv.gz", &gzip(body.as_bytes()));
        for (path, stripe) in [(&path, 1), (&path, 5), (&path, 1 << 20), (&packed, 1)] {
            let source = open(path, TextFormat::Csv, TextScanOptions::default(), stripe).unwrap();
            assert_eq!(
                types(&source),
                [DataType::Int64, DataType::Utf8, DataType::Utf8]
            );
            expect_rows(&source, &expected, &format!("{path:?} stripe {stripe}"));
        }

        // Short and long rows are corrupt by default (`null_padding = false`); explicit
        // `null_padding = true` pads short rows with NULL.
        let ragged = dir.write("ragged.csv", b"a,b,c\n1,2\n3,4,5,6\n7,8,9\n");
        let sampled_late = csv_options(|o| o.sample_size = 1);
        assert!(open(&ragged, TextFormat::Csv, TextScanOptions::default(), 3).is_err());
        assert!(open(&ragged, TextFormat::Csv, sampled_late, 3).is_err());
        let skip_default = csv_options(|o| o.ignore_errors = true);
        expect_rows(
            &open(&ragged, TextFormat::Csv, skip_default, 3).unwrap(),
            &vec![vec![int(7), int(8), int(9)]],
            "ragged ignore_errors default null_padding=false",
        );
        let padded_skip = csv_options(|o| {
            o.ignore_errors = true;
            o.null_padding = true;
        });
        expect_rows(
            &open(&ragged, TextFormat::Csv, padded_skip, 3).unwrap(),
            &vec![
                vec![int(1), int(2), null(DataType::Int64)],
                vec![int(7), int(8), int(9)],
            ],
            "ragged ignore_errors with null_padding=true",
        );
        let padded_late = csv_options(|o| {
            o.sample_size = 1;
            o.null_padding = true;
        });
        expect_corruption(
            &open(&ragged, TextFormat::Csv, padded_late, 3).unwrap(),
            "ragged long row with null_padding=true",
        );

        // An unterminated quote at EOF is corrupt; recovery resumes at the next line.
        let open_quote = dir.write("open_quote.csv", b"id,txt\n1,ok\n2,\"never closed\n3,x\n");
        assert!(open(&open_quote, TextFormat::Csv, TextScanOptions::default(), 3).is_err());
        expect_corruption(
            &open(
                &open_quote,
                TextFormat::Csv,
                csv_options(|o| o.sample_size = 1),
                3,
            )
            .unwrap(),
            "unterminated quote",
        );
        let skip = csv_options(|o| o.ignore_errors = true);
        expect_rows(
            &open(&open_quote, TextFormat::Csv, skip, 3).unwrap(),
            &vec![vec![int(1), text("ok")], vec![int(3), text("x")]],
            "unterminated quote ignore_errors",
        );
    }

    fn float_bits(value: &ScalarValue) -> u64 {
        match value {
            ScalarValue::Float64(v) => v.to_bits(),
            other => panic!("expected Float64, found {other:?}"),
        }
    }

    #[test]
    fn numeric_inference_widens_or_rejects_and_never_wraps() {
        let dir = TextInputs::new();
        let f = ScalarValue::Float64;
        // (CSV cells, JSON values, CSV type and values, JSON type and values)
        let cases: Vec<(&[&str], DataType, Vec<ScalarValue>)> = vec![
            (
                &["-9223372036854775808", "9223372036854775807"],
                DataType::Int64,
                vec![int(i64::MIN), int(i64::MAX)],
            ),
            (
                &["18446744073709551615", "9223372036854775808"],
                DataType::UInt64,
                vec![ScalarValue::UInt64(u64::MAX), ScalarValue::UInt64(1 << 63)],
            ),
            (
                &["-1", "18446744073709551615"],
                DataType::Decimal(20, 0),
                vec![
                    ScalarValue::Decimal128(-1, 20, 0),
                    ScalarValue::Decimal128(i128::from(u64::MAX), 20, 0),
                ],
            ),
            (
                &["1.5", "-0.0", "1e308", "-1E-400", "2E2"],
                DataType::Float64,
                vec![f(1.5), f(-0.0), f(1e308), f(-0.0), f(200.0)],
            ),
        ];
        for (cells, dt, values) in &cases {
            let csv = dir.write("n.csv", format!("v\n{}\n", cells.join("\n")).as_bytes());
            let jsonl = dir.write(
                "n.jsonl",
                cells
                    .iter()
                    .map(|v| format!("{{\"v\":{v}}}\n"))
                    .collect::<String>()
                    .replace("\"v\":-0.0", "\"v\":-0")
                    .as_bytes(),
            );
            for (path, format) in [(&csv, TextFormat::Csv), (&jsonl, TextFormat::Jsonl)] {
                let source = open(path, format, TextScanOptions::default(), 5).unwrap();
                assert_eq!(
                    types(&source),
                    std::slice::from_ref(dt),
                    "{cells:?} {format:?}"
                );
                let expected = values.iter().map(|v| vec![v.clone()]).collect();
                expect_rows(&source, &expected, &format!("{cells:?} {format:?}"));
                if *dt == DataType::Float64 {
                    let rows = scan_modes(&source).remove(0).unwrap();
                    for (row, value) in rows.iter().zip(values) {
                        assert_eq!(float_bits(&row[0]), float_bits(value), "{cells:?}");
                    }
                }
            }
        }

        // Pure integer spellings overflowing i64/u64 stay lossless Utf8 in CSV (never rounded to
        // Float64), while JSON numbers without string quotes remain Float64.
        let overflow_cells = ["18446744073709551616", "-9223372036854775809"];
        let overflow_csv = dir.write(
            "overflow.csv",
            format!("v\n{}\n", overflow_cells.join("\n")).as_bytes(),
        );
        let overflow_src = open(
            &overflow_csv,
            TextFormat::Csv,
            TextScanOptions::default(),
            5,
        )
        .unwrap();
        assert_eq!(types(&overflow_src), [DataType::Utf8]);
        expect_rows(
            &overflow_src,
            &overflow_cells.iter().map(|s| vec![text(s)]).collect(),
            "overflow csv lossless utf8",
        );
        let overflow_jsonl = dir.write(
            "overflow.jsonl",
            overflow_cells
                .iter()
                .map(|v| format!("{{\"v\":{v}}}\n"))
                .collect::<String>()
                .as_bytes(),
        );
        let overflow_json_src = open(
            &overflow_jsonl,
            TextFormat::Jsonl,
            TextScanOptions::default(),
            5,
        )
        .unwrap();
        assert_eq!(types(&overflow_json_src), [DataType::Float64]);
        expect_rows(
            &overflow_json_src,
            &vec![
                vec![f(18446744073709551616.0)],
                vec![f(-9223372036854775809.0)],
            ],
            "overflow jsonl float64",
        );

        // Non-finite, non-decimal, and leading-`+` spellings stay text, while ordinary numeric
        // whitespace is trimmed for integer columns.
        let csv = dir.write(
            "words.csv",
            b"w,n,plus\nNaN, 5,+5\nInfinity,7 ,+0\n-Infinity,\t-8,+8613800138000\ninf,0,12\n1e309,0,34\n0x10,1,56\n",
        );
        let source = open(&csv, TextFormat::Csv, TextScanOptions::default(), 4).unwrap();
        assert_eq!(
            types(&source),
            [DataType::Utf8, DataType::Int64, DataType::Utf8]
        );
        expect_rows(
            &source,
            &[
                ("NaN", 5, "+5"),
                ("Infinity", 7, "+0"),
                ("-Infinity", -8, "+8613800138000"),
                ("inf", 0, "12"),
                ("1e309", 0, "34"),
                ("0x10", 1, "56"),
            ]
            .iter()
            .map(|(w, n, p)| vec![text(w), int(*n), text(p)])
            .collect(),
            "non-finite and leading-plus words",
        );

        // Values past the inferred type beyond the sample are corrupt, never wrapped or saturated.
        for (body, format) in [
            ("v\n1\n9223372036854775808\n", TextFormat::Csv),
            ("v\n1\n-9223372036854775809\n", TextFormat::Csv),
            ("v\n1\n1.0\n", TextFormat::Csv),
            ("v\n1.5\n1e309\n", TextFormat::Csv),
            ("v\n1.5\n-1e309\n", TextFormat::Csv),
            (
                "{\"v\":1}\n{\"v\":9223372036854775808}\n",
                TextFormat::Jsonl,
            ),
            ("{\"v\":1}\n{\"v\":1.0}\n", TextFormat::Jsonl),
            ("{\"v\":1}\n{\"v\":1e2}\n", TextFormat::Jsonl),
            ("{\"v\":1}\n{\"v\":-0}\n", TextFormat::Jsonl),
            ("{\"v\":1.5}\n{\"v\":1e309}\n", TextFormat::Jsonl),
            (
                "{\"v\":1}\n{\"v\":18446744073709551616}\n",
                TextFormat::Jsonl,
            ),
        ] {
            let path = dir.write(
                if format == TextFormat::Csv {
                    "late.csv"
                } else {
                    "late.jsonl"
                },
                body.as_bytes(),
            );
            let sampled = csv_options(|o| o.sample_size = 1);
            expect_corruption(&open(&path, format, sampled, 4).unwrap(), body);
            let skip = csv_options(|o| {
                o.sample_size = 1;
                o.ignore_errors = true;
            });
            let source = open(&path, format, skip, 4).unwrap();
            for result in scan_modes(&source) {
                assert_eq!(result.unwrap().len(), 1, "{body}");
            }
        }
        // Unsampled spellings that do fit the inferred type.
        for (body, format, expected) in [
            ("v\n1.5\ninf\n-Infinity\n", TextFormat::Csv, None),
            ("v\n1.5\n1e-400\n", TextFormat::Csv, Some(f(0.0))),
            (
                "{\"v\":1.5}\n{\"v\":-1e-400}\n",
                TextFormat::Jsonl,
                Some(f(-0.0)),
            ),
            ("{\"v\":1.5}\n{\"v\":7}\n", TextFormat::Jsonl, Some(f(7.0))),
        ] {
            let path = dir.write("fits.txt", body.as_bytes());
            let sampled = csv_options(|o| o.sample_size = 1);
            let source = open(&path, format, sampled, 4).unwrap();
            for result in scan_modes(&source) {
                let rows = result.unwrap_or_else(|e| panic!("{body}: {e:?}"));
                assert_eq!(
                    rows.len(),
                    body.lines().count() - 1 + usize::from(format == TextFormat::Jsonl)
                );
                if let Some(expected) = &expected {
                    assert_eq!(rows.last().unwrap()[0], *expected, "{body}");
                }
            }
        }
        // A JSON exponent overflow in the sample is a clean inference error.
        let path = dir.write("overflow.jsonl", b"{\"v\":1e400}\n");
        assert_eq!(
            open(&path, TextFormat::Jsonl, TextScanOptions::default(), 4)
                .err()
                .unwrap()
                .code,
            ErrorCode::DataCorruption
        );
    }

    fn nested(depth: usize, open: char, close: char) -> String {
        let mut out = String::with_capacity(depth * 8);
        for _ in 0..depth {
            out.push(open);
            if open == '{' {
                out.push_str("\"k\":");
            }
        }
        out.push('1');
        for _ in 0..depth {
            out.push(close);
        }
        out
    }

    #[test]
    fn deeply_nested_json_is_rejected_or_preserved_on_a_small_stack() {
        let dir = TextInputs::new();
        for depth in [500, 1000, 2000] {
            for (open_char, close_char) in [('[', ']'), ('{', '}')] {
                let deep = nested(depth, open_char, close_char);
                let lines = format!(
                    "{{\"id\":0,\"v\":[1]}}\n{{\"id\":1,\"v\":{deep}}}\n{{\"id\":2,\"v\":{{}}}}\n"
                );
                let document = format!("[{}]", lines.trim_end().replace('\n', ","));
                for (name, body) in [("deep.jsonl", &lines), ("deep.json", &document)] {
                    let path = dir.write(name, body.as_bytes());
                    let context = format!("{name} depth {depth} {open_char}");
                    // Sampling the deep row either rejects it or keeps it as a Variant.
                    match open(&path, TextFormat::Jsonl, TextScanOptions::default(), 64) {
                        Ok(source) => {
                            for result in scan_modes(&source) {
                                match result {
                                    Ok(rows) => assert_eq!(rows.len(), 3, "{context}"),
                                    Err(error) => {
                                        assert_eq!(
                                            error.code,
                                            ErrorCode::DataCorruption,
                                            "{context}"
                                        )
                                    }
                                }
                            }
                        }
                        Err(error) => {
                            assert_eq!(error.code, ErrorCode::DataCorruption, "{context}")
                        }
                    }
                    // Past the sample, the reader must not overflow the 2 MiB test stack.
                    for ignore_errors in [false, true] {
                        let options = csv_options(|o| {
                            o.sample_size = 1;
                            o.ignore_errors = ignore_errors;
                        });
                        let source = open(&path, TextFormat::Jsonl, options, 64).unwrap();
                        assert_eq!(types(&source), [DataType::Int64, DataType::Variant]);
                        for result in scan_modes(&source) {
                            match result {
                                Ok(rows) => {
                                    let ids: Vec<_> = rows.iter().map(|r| r[0].clone()).collect();
                                    if ids.len() == 3 {
                                        let ScalarValue::Variant(v) = &rows[1][1] else {
                                            panic!("{context}: {:?}", rows[1][1]);
                                        };
                                        assert_eq!(v.to_json_string(), deep, "{context}");
                                    } else {
                                        assert!(ignore_errors, "{context}");
                                        assert_eq!(ids, [int(0), int(2)], "{context}");
                                    }
                                }
                                Err(error) => {
                                    assert!(!ignore_errors, "{context}: {error:?}");
                                    assert_eq!(error.code, ErrorCode::DataCorruption, "{context}");
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn json_framing_keys_and_escapes_follow_one_record_model() {
        let dir = TextInputs::new();
        let long = "é".repeat(70_000);
        let records = [
            format!("{{\"id\":1,\"s\":\"{long}\",\"m\":1}}"),
            "{}".to_owned(),
            "{\"id\":3,\"s\":null,\"m\":\"x\"}".to_owned(),
            "{\"id\":4,\"s\":\"\\u00e9\\ud83e\\udd86\\n\\\"\\\\\",\"m\":[1,{\"a\":null}]}"
                .to_owned(),
            "{\"id\":0,\"id\":5,\"s\":\"dup\"}".to_owned(),
        ];
        let expected_s = [
            text(&long),
            null(DataType::Utf8),
            null(DataType::Utf8),
            text("é🦆\n\"\\"),
            text("dup"),
        ];
        let ids = [int(1), null(DataType::Int64), int(3), int(4), int(5)];
        let ndjson = records.join("\n");
        let crlf = format!("{}\r\n\r\n", records.join("\r\n\r\n"));
        let array = format!("[\n  {}\n]\n", records.join(",\n  "));
        for (name, body) in [
            ("rows.jsonl", &ndjson),
            ("crlf.ndjson", &crlf),
            ("array.json", &array),
            ("array.jsonl", &array),
        ] {
            let path = dir.write(name, body.as_bytes());
            for stripe in [64, 1 << 20] {
                let source =
                    open(&path, TextFormat::Jsonl, TextScanOptions::default(), stripe).unwrap();
                let schema = source.schema();
                for (key, dt) in [
                    ("id", DataType::Int64),
                    ("s", DataType::Utf8),
                    ("m", DataType::Variant),
                ] {
                    assert_eq!(schema.field(schema.index_of(key).unwrap()).data_type, dt);
                }
                assert_eq!(schema.len(), 3, "{name}");
                let order = ["id", "s", "m"];
                for (mode, result) in scan_named(&source, &order).into_iter().enumerate() {
                    let rows = result.unwrap_or_else(|e| panic!("{name} {mode}: {e:?}"));
                    assert_eq!(rows.len(), 5, "{name} {mode}");
                    for (row, (id, s)) in rows.iter().zip(ids.iter().zip(&expected_s)) {
                        assert_eq!((&row[0], &row[1]), (id, s), "{name} {mode}");
                    }
                    assert!(matches!(rows[1][2], ScalarValue::Null(_)), "{name}");
                    let ScalarValue::Variant(m) = &rows[3][2] else {
                        panic!("{name}: {:?}", rows[3][2]);
                    };
                    assert_eq!(m.to_json_string(), "[1,{\"a\":null}]");
                }
            }
        }

        // A malformed line or a lone surrogate fails the scan unless errors are ignored.
        for bad in [
            "{\"id\":2,\"s\":\"x\"",
            "{\"id\":2,\"s\":\"\\ud800\"}",
            "{\"id\":2,\"s\":\"\\udc00x\"}",
            "not json",
            "[1,2]",
            "{\"id\":2}}",
        ] {
            let body = format!("{{\"id\":1,\"s\":\"a\"}}\n{bad}\n{{\"id\":3,\"s\":\"c\"}}\n");
            let path = dir.write("bad.jsonl", body.as_bytes());
            assert!(
                open(&path, TextFormat::Jsonl, TextScanOptions::default(), 8).is_err(),
                "{bad}"
            );
            expect_corruption(
                &open(
                    &path,
                    TextFormat::Jsonl,
                    csv_options(|o| o.sample_size = 1),
                    8,
                )
                .unwrap(),
                bad,
            );
            for sample_size in [1, 100] {
                let skip = csv_options(|o| {
                    o.ignore_errors = true;
                    o.sample_size = sample_size;
                });
                let source = open(&path, TextFormat::Jsonl, skip, 8).unwrap();
                expect_named_rows(
                    &source,
                    &["id", "s"],
                    &vec![vec![int(1), text("a")], vec![int(3), text("c")]],
                    bad,
                );
            }
        }
    }

    fn column(dt: &DataType, values: &[ScalarValue]) -> Vector {
        Vector::from_scalars(dt, values).unwrap()
    }

    fn sink(path: &Path, format: SinkFormat, batch: &RowVector) {
        let config = SinkConfig {
            format,
            ..SinkConfig::new(path)
        };
        let staging = staging_dir_for(&config.target_path, &new_run_id());
        let mut writer =
            DriverSinkWriter::new(config.clone(), (*batch.schema).clone(), staging, 0, 0).unwrap();
        writer.write_batch(batch).unwrap();
        let outcome = writer.finish().unwrap();
        let summary = commit_sink(&config, &batch.schema, vec![outcome]).unwrap();
        assert_eq!(summary.rows_written, batch.num_rows as u64);
    }

    #[test]
    fn text_sinks_round_trip_escapes_nulls_and_float_signs() {
        let dir = TextInputs::new();
        let strings = [
            Some("plain"),
            Some(""),
            None,
            Some("a,b"),
            Some("q\"uote\""),
            Some("multi\nline"),
            Some("cr\r\nlf\r"),
            Some("NULL"),
            Some("null"),
            Some("  padded  "),
            Some("\"leading"),
            Some("tab\there"),
            Some("ctl\u{0}\u{1}\u{1f}\u{7f}\u{2028}"),
            Some("東京🦆"),
        ];
        let floats = [
            1.0,
            -0.0,
            0.0,
            2.5,
            1e300,
            -1e-300,
            f64::MAX,
            f64::MIN_POSITIVE,
            5e-324,
            -1.0,
            123456789.0,
            0.1,
            1e16,
            // A significand times an inexact power of ten rounds this one ULP away.
            9.87654321e250,
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("f", DataType::Float64, true),
            Field::new("i", DataType::Int64, true),
        ]));
        let ints = (0..strings.len() as i64)
            .map(|i| match i {
                0 => i64::MIN,
                1 => i64::MAX,
                _ => i,
            })
            .collect::<Vec<_>>();
        let string_values = strings
            .iter()
            .map(|s| s.map_or(null(DataType::Utf8), text))
            .collect::<Vec<_>>();
        let float_values = floats.map(ScalarValue::Float64);
        let int_values = ints.iter().copied().map(int).collect::<Vec<_>>();
        let batch = RowVector::new(
            schema.clone(),
            vec![
                column(&DataType::Utf8, &string_values),
                column(&DataType::Float64, &float_values),
                column(&DataType::Int64, &int_values),
            ],
        )
        .unwrap();
        for (format, name, read_format) in [
            (SinkFormat::Csv, "out.csv", TextFormat::Csv),
            (SinkFormat::Jsonl, "out.jsonl", TextFormat::Jsonl),
        ] {
            let path = dir.0.join(name);
            sink(&path, format.clone(), &batch);
            let bytes = std::fs::read(&path).unwrap();
            if format == SinkFormat::Jsonl {
                for line in std::str::from_utf8(&bytes).unwrap().lines() {
                    serde_json::from_str::<serde_json::Value>(line)
                        .unwrap_or_else(|e| panic!("invalid JSON {line:?}: {e}"));
                }
            }
            for stripe in [3, 1 << 20] {
                let source = open(&path, read_format, TextScanOptions::default(), stripe).unwrap();
                let read_schema = source.schema();
                assert_eq!(read_schema.len(), 3, "{name}");
                for field in &schema.fields {
                    let index = read_schema.index_of(&field.name).unwrap();
                    assert_eq!(
                        read_schema.field(index).data_type,
                        field.data_type,
                        "{name}"
                    );
                }
                for result in scan_named(&source, &["s", "f", "i"]) {
                    let rows = result.unwrap_or_else(|e| panic!("{name}: {e:?}"));
                    assert_eq!(rows.len(), strings.len(), "{name}");
                    for (index, row) in rows.iter().enumerate() {
                        assert_eq!(row[0], string_values[index], "{name} row {index}");
                        assert_eq!(
                            float_bits(&row[1]),
                            floats[index].to_bits(),
                            "{name} {index}"
                        );
                        assert_eq!(row[2], int_values[index], "{name} row {index}");
                    }
                }
            }
        }

        // Non-finite floats have no JSON spelling: the line must stay valid JSON.
        let special = RowVector::new(
            Arc::new(Schema::new(vec![
                Field::new("f", DataType::Float64, true),
                Field::new("d", DataType::Decimal(10, 3), true),
                Field::new("u", DataType::UInt64, true),
            ])),
            vec![
                column(
                    &DataType::Float64,
                    &[
                        ScalarValue::Float64(f64::NAN),
                        ScalarValue::Float64(f64::INFINITY),
                        ScalarValue::Float64(f64::NEG_INFINITY),
                    ],
                ),
                column(
                    &DataType::Decimal(10, 3),
                    &[
                        ScalarValue::Decimal128(-5, 10, 3),
                        ScalarValue::Decimal128(1_234_567, 10, 3),
                        ScalarValue::Decimal128(0, 10, 3),
                    ],
                ),
                column(
                    &DataType::UInt64,
                    &[
                        ScalarValue::UInt64(u64::MAX),
                        ScalarValue::UInt64(0),
                        ScalarValue::UInt64(1),
                    ],
                ),
            ],
        )
        .unwrap();
        let path = dir.0.join("special.jsonl");
        sink(&path, SinkFormat::Jsonl, &special);
        let lines = std::fs::read_to_string(&path).unwrap();
        let parsed = lines
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line)
                    .unwrap_or_else(|e| panic!("invalid JSON {line:?}: {e}"))
            })
            .collect::<Vec<_>>();
        assert_eq!(parsed.len(), 3);
        for (row, decimal) in parsed.iter().zip([-0.005, 1234.567, 0.0]) {
            assert!(row["f"].is_null(), "{row}");
            assert_eq!(row["d"].as_f64(), Some(decimal), "{row}");
        }
        assert_eq!(parsed[0]["u"].as_u64(), Some(u64::MAX));
        // CSV keeps the non-finite spellings, which read back as text rather than numbers.
        let path = dir.0.join("special.csv");
        sink(&path, SinkFormat::Csv, &special);
        let source = open(&path, TextFormat::Csv, TextScanOptions::default(), 1 << 20).unwrap();
        let rows = scan_modes(&source).remove(0).unwrap();
        assert_eq!(rows.len(), 3);
        for row in &rows {
            assert!(
                matches!(&row[0], ScalarValue::Utf8(s) if s.to_ascii_lowercase().contains("inf") || s == "NaN"),
                "{row:?}"
            );
        }
        assert_eq!(
            rows[0][2],
            ScalarValue::Decimal128(i128::from(u64::MAX), 20, 0)
        );

        // A float column of integral values (and its negative zero) stays a float column.
        let integral = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, true)])),
            vec![column(
                &DataType::Float64,
                &[1.0, -0.0, 2.0, 1e20].map(ScalarValue::Float64),
            )],
        )
        .unwrap();
        for (format, name, read_format) in [
            (SinkFormat::Csv, "integral.csv", TextFormat::Csv),
            (SinkFormat::Jsonl, "integral.jsonl", TextFormat::Jsonl),
        ] {
            let path = dir.0.join(name);
            sink(&path, format, &integral);
            let source = open(&path, read_format, TextScanOptions::default(), 1 << 20).unwrap();
            assert_eq!(types(&source), [DataType::Float64], "{name}");
            for result in scan_modes(&source) {
                let bits = result
                    .unwrap()
                    .iter()
                    .map(|row| float_bits(&row[0]))
                    .collect::<Vec<_>>();
                assert_eq!(bits, [1.0, -0.0, 2.0, 1e20].map(f64::to_bits), "{name}");
            }
        }
    }
}

mod iceberg_tables {
    //! Iceberg: delete files with pushdown, field-ID schema evolution, partition
    //! transforms and evolution, and append/overwrite/delete/compact cycles.

    //! Adversarial Iceberg read/write edge cases: delete files combined with pushdown, schema and
    //! partition evolution, every partition transform on boundary values, and full table
    //! lifecycles.

    use std::collections::BTreeSet;
    use std::collections::HashMap;
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::Arc;

    use goose_io::TableSource;
    use goose_io::write_parquet_file_with_field_ids;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_lakehouse::DriverSinkWriter;
    use goose_lakehouse::IcebergTableSource;
    use goose_lakehouse::SinkConfig;
    use goose_lakehouse::SinkFormat;
    use goose_lakehouse::SinkWriteMode;
    use goose_lakehouse::commit_sink;
    use goose_lakehouse::iceberg::CompactionGroupPlan;
    use goose_lakehouse::iceberg::DataCompactionPlan;
    use goose_lakehouse::iceberg::manifest::DataFileEntry;
    use goose_lakehouse::iceberg::manifest::ManifestEntry;
    use goose_lakehouse::iceberg::manifest::ManifestListEntry;
    use goose_lakehouse::iceberg::manifest::PartitionFieldSummary;
    use goose_lakehouse::iceberg::manifest::encode_iceberg_bound;
    use goose_lakehouse::iceberg::manifest::read_manifest_list;
    use goose_lakehouse::iceberg::manifest::write_manifest_file_with_version;
    use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
    use goose_lakehouse::iceberg::metadata::IcebergField;
    use goose_lakehouse::iceberg::metadata::IcebergSchema;
    use goose_lakehouse::iceberg::metadata::IcebergSnapshot;
    use goose_lakehouse::iceberg::metadata::IcebergTableMetadata;
    use goose_lakehouse::iceberg::metadata::PartitionField;
    use goose_lakehouse::iceberg::metadata::PartitionSpec;
    use goose_lakehouse::iceberg::metadata::path_to_file_uri;
    use goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location;
    use goose_lakehouse::iceberg::write_puffin_deletion_vectors;
    use goose_lakehouse::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
    use goose_lakehouse::iceberg::writer::POS_DELETE_POS_FIELD_ID;
    use goose_lakehouse::staging_dir_for;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    // ---------------------------------------------------------------------------------------------
    // Scalar and expression shorthands
    // ---------------------------------------------------------------------------------------------

    fn long(v: i64) -> ScalarValue {
        ScalarValue::Int64(v)
    }

    fn int(v: i32) -> ScalarValue {
        ScalarValue::Int32(v)
    }

    fn text(v: &str) -> ScalarValue {
        ScalarValue::Utf8(v.into())
    }

    fn double(v: f64) -> ScalarValue {
        ScalarValue::Float64(v)
    }

    fn null(dt: DataType) -> ScalarValue {
        ScalarValue::Null(dt)
    }

    fn col(name: &str, dt: DataType) -> Expr {
        goose_ir::col_typed(None, name, dt)
    }

    fn lit(value: ScalarValue) -> Expr {
        Expr::Literal(value)
    }

    fn is_null(expr: Expr) -> Expr {
        Expr::IsNull(Box::new(expr))
    }

    fn batch(schema: &Arc<Schema>, rows: &[Vec<ScalarValue>]) -> RowVector {
        let columns = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, field)| {
                let values: Vec<ScalarValue> = rows.iter().map(|row| row[i].clone()).collect();
                Vector::from_scalars(&field.data_type, &values).unwrap()
            })
            .collect();
        RowVector::new(Arc::clone(schema), columns).unwrap()
    }

    /// Plans with tiny morsels so row-group splits and position offsets are exercised, then
    /// returns the sorted rows.
    fn scan(
        src: &IcebergTableSource,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Vec<Vec<ScalarValue>> {
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(projection, filters, 3))
            .unwrap();
        let mut rows = Vec::new();
        for morsel in &morsels {
            for out in src.read_morsel(morsel, 2).unwrap() {
                let out = out.compact();
                for r in 0..out.num_rows {
                    rows.push(out.get_row(r));
                }
            }
        }
        rows.sort();
        rows
    }

    fn sorted(mut rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<ScalarValue>> {
        rows.sort();
        rows
    }

    // ---------------------------------------------------------------------------------------------
    // Hand-crafted table fixture
    // ---------------------------------------------------------------------------------------------

    /// `(name, physical type, field id)` for one Parquet column.
    type Col = (&'static str, DataType, i32);

    /// Partition tuple of one data or delete file, keyed by partition field name.
    type Partition = HashMap<String, Option<ScalarValue>>;

    /// `(projection, filters, expected rows)` for one scan.
    type ScanCase = (Vec<usize>, Vec<Expr>, Vec<Vec<ScalarValue>>);

    struct Fixture {
        dir: PathBuf,
        uri: String,
        files: usize,
        owned: bool,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            if self.owned {
                let _ = std::fs::remove_dir_all(&self.dir);
            }
        }
    }

    fn ice_field(id: i32, name: &str, required: bool, ty: &str) -> IcebergField {
        IcebergField {
            doc: None,
            id,
            name: name.into(),
            required,
            ty: ty.into(),
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        }
    }

    fn ice_schema(schema_id: i32, fields: Vec<IcebergField>) -> IcebergSchema {
        IcebergSchema {
            identifier_field_ids: Vec::new(),
            schema_type: "struct".into(),
            schema_id,
            fields,
        }
    }

    fn spec(spec_id: i32, fields: &[(i32, i32, &str, &str)]) -> PartitionSpec {
        PartitionSpec {
            spec_id,
            fields: fields
                .iter()
                .map(|&(source_id, field_id, name, transform)| PartitionField {
                    source_id: Some(source_id),
                    source_ids: None,
                    field_id,
                    name: name.into(),
                    transform: transform.into(),
                })
                .collect(),
        }
    }

    fn empty_entry(content: i32, file_path: String, record_count: i64, size: i64) -> DataFileEntry {
        DataFileEntry {
            content,
            file_path,
            file_format: "PARQUET".into(),
            partition: HashMap::new(),
            record_count,
            file_size_in_bytes: size,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        }
    }

    fn is_nan(v: &ScalarValue) -> bool {
        matches!(v, ScalarValue::Float32(f) if f.is_nan())
            || matches!(v, ScalarValue::Float64(f) if f.is_nan())
    }

    impl Fixture {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "goose-iceberg-edge-{tag}-{}",
                goose_io::new_run_id()
            ));
            std::fs::create_dir_all(dir.join("data")).unwrap();
            std::fs::create_dir_all(dir.join("metadata")).unwrap();
            let uri = path_to_file_uri(&dir).unwrap();
            Self {
                dir,
                uri,
                files: 0,
                owned: true,
            }
        }

        fn next_path(&mut self, sub: &str, ext: &str) -> (PathBuf, String) {
            self.files += 1;
            let rel = format!("{sub}/f{:04}.{ext}", self.files);
            (self.dir.join(&rel), goose_io::child_uri(&self.uri, &rel))
        }

        fn write(
            &mut self,
            cols: &[Col],
            rows: &[Vec<ScalarValue>],
            rg_rows: usize,
        ) -> (PathBuf, String) {
            let schema = Arc::new(Schema::new(
                cols.iter()
                    .map(|(name, dt, _)| Field::new(*name, dt.clone(), true))
                    .collect(),
            ));
            let ids: Vec<i32> = cols.iter().map(|c| c.2).collect();
            let (path, uri) = self.next_path("data", "parquet");
            write_parquet_file_with_field_ids(
                &path,
                &schema,
                &ids,
                &[batch(&schema, rows)],
                rg_rows,
            )
            .unwrap();
            (path, uri)
        }

        /// Data file whose manifest bounds use the stored (physical) type, as an external writer
        /// records them before any later type promotion.
        fn data(
            &mut self,
            cols: &[Col],
            rows: &[Vec<ScalarValue>],
            rg_rows: usize,
        ) -> DataFileEntry {
            let (path, uri) = self.write(cols, rows, rg_rows);
            let mut entry = empty_entry(
                0,
                uri,
                rows.len() as i64,
                std::fs::metadata(&path).unwrap().len() as i64,
            );
            for (i, (_, _, id)) in cols.iter().enumerate() {
                let values: Vec<&ScalarValue> = rows.iter().map(|r| &r[i]).collect();
                let nulls = values.iter().filter(|v| v.is_null()).count() as i64;
                let ordered: Vec<&&ScalarValue> = values
                    .iter()
                    .filter(|v| !v.is_null() && !is_nan(v))
                    .collect();
                let min = ordered.iter().min_by(|a, b| a.sql_partial_cmp(b).unwrap());
                let max = ordered.iter().max_by(|a, b| a.sql_partial_cmp(b).unwrap());
                entry.null_value_counts.insert(*id, nulls);
                entry.value_counts.insert(*id, rows.len() as i64);
                if let Some(bytes) = min.and_then(|v| encode_iceberg_bound(v)) {
                    entry.lower_bounds.insert(*id, bytes);
                }
                if let Some(bytes) = max.and_then(|v| encode_iceberg_bound(v)) {
                    entry.upper_bounds.insert(*id, bytes);
                }
            }
            entry
        }

        fn pos_delete(&mut self, targets: &[(&DataFileEntry, i64)]) -> DataFileEntry {
            let cols: [Col; 2] = [
                ("file_path", DataType::Utf8, POS_DELETE_FILE_PATH_FIELD_ID),
                ("pos", DataType::Int64, POS_DELETE_POS_FIELD_ID),
            ];
            let mut rows: Vec<Vec<ScalarValue>> = targets
                .iter()
                .map(|(file, pos)| vec![text(&file.file_path), long(*pos)])
                .collect();
            rows.sort();
            let (path, uri) = self.write(&cols, &rows, 1024);
            empty_entry(
                1,
                uri,
                rows.len() as i64,
                std::fs::metadata(&path).unwrap().len() as i64,
            )
        }

        fn eq_delete(&mut self, cols: &[Col], rows: &[Vec<ScalarValue>]) -> DataFileEntry {
            let (path, uri) = self.write(cols, rows, 1024);
            let mut entry = empty_entry(
                2,
                uri,
                rows.len() as i64,
                std::fs::metadata(&path).unwrap().len() as i64,
            );
            entry.equality_ids = cols.iter().map(|c| c.2).collect();
            entry
        }

        /// One Puffin file holding a deletion vector for every listed data file.
        fn dvs(&mut self, targets: &[(&DataFileEntry, Vec<u64>)]) -> Vec<DataFileEntry> {
            let (path, uri) = self.next_path("data", "puffin");
            let by_file: Vec<(String, Vec<u64>)> = targets
                .iter()
                .map(|(file, positions)| (file.file_path.clone(), positions.clone()))
                .collect();
            let written = write_puffin_deletion_vectors(&path, 0, 0, &by_file).unwrap();
            let size = std::fs::metadata(&path).unwrap().len() as i64;
            written
                .into_iter()
                .zip(targets)
                .map(|(dv, (target, _))| {
                    let mut entry = empty_entry(1, uri.clone(), dv.cardinality as i64, size);
                    entry.file_format = "PUFFIN".into();
                    entry.referenced_data_file = Some(dv.referenced_data_file);
                    entry.content_offset = Some(dv.content_offset);
                    entry.content_size_in_bytes = Some(dv.content_size_in_bytes);
                    entry.partition = target.partition.clone();
                    entry
                })
                .collect()
        }

        fn manifest(
            &mut self,
            schema: &IcebergSchema,
            spec: &PartitionSpec,
            format_version: u8,
            snapshot_id: i64,
            files: Vec<(i64, DataFileEntry)>,
        ) -> ManifestListEntry {
            let content = i32::from(files.iter().any(|(_, f)| f.content != 0));
            let rows: i64 = files.iter().map(|(_, f)| f.record_count).sum();
            let seq = files.iter().map(|(s, _)| *s).max().unwrap_or(0);
            let min_seq = files.iter().map(|(s, _)| *s).min().unwrap_or(0);
            let summaries = spec
                .fields
                .iter()
                .map(|pf| {
                    let values: Vec<Option<&ScalarValue>> = files
                        .iter()
                        .map(|(_, f)| f.partition.get(&pf.name).and_then(|v| v.as_ref()))
                        .collect();
                    let ordered: Vec<&ScalarValue> = values
                        .iter()
                        .flatten()
                        .copied()
                        .filter(|v| !v.is_null() && !is_nan(v))
                        .collect();
                    let lo = ordered.iter().min_by(|a, b| a.sql_partial_cmp(b).unwrap());
                    let hi = ordered.iter().max_by(|a, b| a.sql_partial_cmp(b).unwrap());
                    PartitionFieldSummary {
                        contains_null: values.iter().any(|v| v.is_none_or(ScalarValue::is_null)),
                        contains_nan: Some(values.iter().flatten().any(|v| is_nan(v))),
                        lower_bound: lo.and_then(|v| encode_iceberg_bound(v)),
                        upper_bound: hi.and_then(|v| encode_iceberg_bound(v)),
                    }
                })
                .collect();
            let entries: Vec<ManifestEntry> = files
                .into_iter()
                .map(|(seq, data_file)| ManifestEntry {
                    status: 1,
                    snapshot_id: Some(snapshot_id),
                    sequence_number: Some(seq),
                    file_sequence_number: Some(seq),
                    first_row_id: None,
                    data_file,
                })
                .collect();
            let (path, uri) = self.next_path("metadata", "avro");
            write_manifest_file_with_version(&path, schema, Some(spec), &entries, format_version)
                .unwrap();
            ManifestListEntry {
                manifest_path: uri,
                manifest_length: std::fs::metadata(&path).unwrap().len() as i64,
                partition_spec_id: spec.spec_id,
                content,
                sequence_number: seq,
                min_sequence_number: min_seq,
                added_snapshot_id: snapshot_id,
                added_files_count: Some(entries.len() as i32),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(rows),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: Some(summaries),
                first_row_id: None,
            }
        }

        fn snapshot(
            &mut self,
            format_version: u8,
            snapshot_id: i64,
            sequence_number: i64,
            schema_id: i32,
            manifests: &[&ManifestListEntry],
        ) -> IcebergSnapshot {
            let (path, uri) = self.next_path("metadata", "avro");
            let parent = (snapshot_id > 1).then_some(snapshot_id - 1);
            let owned: Vec<ManifestListEntry> = manifests.iter().map(|m| (*m).clone()).collect();
            write_manifest_list_with_meta(
                &path,
                &owned,
                format_version,
                snapshot_id,
                parent,
                sequence_number,
            )
            .unwrap();
            IcebergSnapshot {
                snapshot_id,
                parent_snapshot_id: parent,
                sequence_number: sequence_number.try_into().unwrap(),
                timestamp_ms: 1_700_000_000_000 + snapshot_id,
                manifest_list: uri,
                schema_id: Some(schema_id),
                summary: std::collections::BTreeMap::from([(
                    "operation".to_string(),
                    "overwrite".to_string(),
                )]),
                first_row_id: None,
                added_rows: None,
            }
        }

        fn publish(
            &mut self,
            format_version: i32,
            schemas: Vec<IcebergSchema>,
            specs: Vec<PartitionSpec>,
            snapshots: Vec<IcebergSnapshot>,
        ) {
            let meta = IcebergTableMetadata {
                format_version,
                table_uuid: "00000000-0000-4000-8000-00000000e0e0".into(),
                location: self.uri.clone(),
                last_sequence_number: snapshots
                    .iter()
                    .map(|s| i64::try_from(s.sequence_number).unwrap())
                    .max()
                    .unwrap_or(0),
                last_updated_ms: 1_700_000_000_000,
                last_column_id: schemas
                    .iter()
                    .flat_map(|s| &s.fields)
                    .map(|f| f.id)
                    .max()
                    .unwrap_or(0),
                current_schema_id: schemas.last().unwrap().schema_id,
                schemas,
                default_spec_id: specs.last().unwrap().spec_id,
                partition_specs: specs,
                properties: HashMap::new(),
                current_snapshot_id: snapshots.last().map(|s| s.snapshot_id),
                snapshots,
                next_row_id: (format_version >= 3).then_some(1_000_000),
                extra: HashMap::new(),
            };
            publish_metadata(&self.dir, &meta);
        }

        fn open(&self, snapshot: Option<i64>) -> IcebergTableSource {
            IcebergTableSource::open("edge", &self.dir, snapshot).unwrap()
        }
    }

    fn current_version(dir: &Path) -> u64 {
        std::fs::read_to_string(dir.join("metadata/version-hint.text"))
            .map(|s| s.trim().parse().unwrap())
            .unwrap_or(0)
    }

    fn publish_metadata(dir: &Path, meta: &IcebergTableMetadata) {
        let version = current_version(dir) + 1;
        std::fs::write(
            dir.join(format!("metadata/v{version}.metadata.json")),
            serde_json::to_vec_pretty(meta).unwrap(),
        )
        .unwrap();
        std::fs::write(dir.join("metadata/version-hint.text"), version.to_string()).unwrap();
    }

    // ---------------------------------------------------------------------------------------------
    // Partition transforms, computed independently from the specification.
    // ---------------------------------------------------------------------------------------------

    fn murmur3_32(input: &[u8]) -> u32 {
        let (c1, c2) = (0xcc9e_2d51u32, 0x1b87_3593u32);
        let mut h = 0u32;
        let (words, tail) = input.as_chunks::<4>();
        for word in words {
            let k = u32::from_le_bytes(*word)
                .wrapping_mul(c1)
                .rotate_left(15)
                .wrapping_mul(c2);
            h = (h ^ k)
                .rotate_left(13)
                .wrapping_mul(5)
                .wrapping_add(0xe654_6b64);
        }
        let mut k = 0u32;
        for (i, b) in tail.iter().enumerate() {
            k |= u32::from(*b) << (8 * i);
        }
        if !tail.is_empty() {
            h ^= k.wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
        }
        h ^= input.len() as u32;
        h ^= h >> 16;
        h = h.wrapping_mul(0x85eb_ca6b);
        h ^= h >> 13;
        h = h.wrapping_mul(0xc2b2_ae35);
        h ^ (h >> 16)
    }

    fn bucket_long(v: i64, n: i32) -> i32 {
        (murmur3_32(&v.to_le_bytes()) as i32 & i32::MAX) % n
    }

    fn civil(days: i32) -> (i32, u32) {
        let (y, m, _) = goose_ir::types::civil_from_days(days);
        (y, m)
    }

    const MICROS_PER_DAY: i64 = 86_400_000_000;
    const MICROS_PER_HOUR: i64 = 3_600_000_000;

    fn ts_days(us: i64) -> i32 {
        us.div_euclid(MICROS_PER_DAY) as i32
    }

    fn month_of_days(days: i32) -> i32 {
        let (y, m) = civil(days);
        (y - 1970) * 12 + m as i32 - 1
    }

    /// Reference row evaluation using SQL ordering (NULL never matches, NaN sorts last).
    fn matches(value: &ScalarValue, op: goose_ir::BinaryOp, literal: &ScalarValue) -> bool {
        use std::cmp::Ordering::*;

        use goose_ir::BinaryOp::*;
        let Some(ord) = value.sql_partial_cmp(literal) else {
            return false;
        };
        match op {
            Eq => ord == Equal,
            Lt => ord == Less,
            LtEq => ord != Greater,
            Gt => ord == Greater,
            GtEq => ord != Less,
            _ => unreachable!(),
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Tests
    // ---------------------------------------------------------------------------------------------

    fn check_bad_delete(make: impl FnOnce(&mut Fixture, &DataFileEntry) -> DataFileEntry) {
        let mut fx = Fixture::new("bad-delete");
        let schema = ice_schema(
            0,
            vec![
                ice_field(1, "id", true, "long"),
                ice_field(2, "k", false, "string"),
            ],
        );
        let spec = spec(0, &[]);
        let rows = (0..5)
            .map(|i| vec![long(i), text("key")])
            .collect::<Vec<_>>();
        let data = fx.data(
            &[("id", DataType::Int64, 1), ("k", DataType::Utf8, 2)],
            &rows,
            5,
        );
        let delete = make(&mut fx, &data);
        let m1 = fx.manifest(&schema, &spec, 2, 1, vec![(1, data)]);
        let m2 = fx.manifest(&schema, &spec, 2, 2, vec![(2, delete)]);
        let snapshot = fx.snapshot(2, 2, 2, 0, &[&m1, &m2]);
        fx.publish(2, vec![schema], vec![spec], vec![snapshot]);
        let src = fx.open(None);
        let result = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 5))
            .and_then(|(morsels, _)| {
                for m in morsels {
                    src.read_morsel(&m, 5)?;
                }
                Ok(())
            });
        assert_eq!(
            result.unwrap_err().code,
            goose_ir::ErrorCode::DataCorruption
        );
    }

    #[test]
    fn position_delete_requires_both_fields() {
        for missing in 0..2 {
            check_bad_delete(|fx, data| {
                let cols = [
                    ("file_path", DataType::Utf8, POS_DELETE_FILE_PATH_FIELD_ID),
                    ("pos", DataType::Int64, POS_DELETE_POS_FIELD_ID),
                ];
                let mut rows = [
                    vec![text(&data.file_path), long(1)],
                    vec![text(&data.file_path), long(3)],
                ];
                rows[1][missing] = null(cols[missing].1.clone());
                let (path, uri) = fx.write(&cols, &rows, 2);
                empty_entry(1, uri, 2, path.metadata().unwrap().len() as i64)
            });
        }
    }

    #[test]
    fn position_delete_requires_dictionary() {
        check_bad_delete(|fx, data| {
            let delete = fx.pos_delete(&[(data, 1), (data, 3)]);
            let path = fx
                .dir
                .join("data")
                .join(Path::new(&delete.file_path).file_name().unwrap());
            let mut bytes = std::fs::read(&path).unwrap();
            assert_eq!(bytes[5], 4);
            bytes[5] = 2;
            std::fs::write(path, bytes).unwrap();
            delete
        });
    }

    #[test]
    fn equality_delete_requires_complete_suffix() {
        check_bad_delete(|fx, _| {
            let (path, uri) = fx.next_path("data", "parquet");
            super::parquet_files::malformed_delta_key(&path);
            let mut entry = empty_entry(2, uri, 1, path.metadata().unwrap().len() as i64);
            entry.equality_ids = vec![2];
            entry
        });
    }

    /// Positional deletes (Parquet in v2, Puffin deletion vectors in v3) and equality deletes with
    /// NULL keys, checked against sequence-number rules, projection that drops the delete keys,
    /// filters on deleted and surviving rows, file pruning by bounds and time travel.
    #[test]
    fn deletes_follow_sequence_rules_with_null_keys_pushdown_and_time_travel() {
        use DataType::*;
        // Four-row groups are split by three-row morsels, so positions start mid-group.
        for (format_version, group_rows) in [(2u8, 2), (3, 2), (2, 4), (3, 4)] {
            let mut fx = Fixture::new("deletes");
            let cols: [Col; 3] = [("id", Int64, 1), ("k", Int32, 2), ("v", Utf8, 3)];
            let schema = ice_schema(
                0,
                vec![
                    ice_field(1, "id", true, "long"),
                    ice_field(2, "k", false, "int"),
                    ice_field(3, "v", false, "string"),
                ],
            );
            let unpartitioned = spec(0, &[]);
            let row = |id: i64, k: Option<i32>, v: &str| {
                vec![long(id), k.map_or(null(Int32), int), text(v)]
            };
            let d1 = fx.data(
                &cols,
                &[
                    row(1, Some(10), "a"),
                    row(2, None, "b"),
                    row(3, Some(30), "c"),
                    row(4, Some(40), "d"),
                    row(5, Some(50), "e"),
                    row(6, Some(10), "f"),
                ],
                group_rows,
            );
            let d2 = fx.data(&cols, &[row(7, Some(10), "g"), row(8, None, "h")], 2);
            let d3 = fx.data(&cols, &[row(9, None, "i"), row(10, Some(90), "j")], 2);
            // Sequence 2: equality deletes for k IN (10, NULL) reach only sequence-1 data.
            let eq1 = fx.eq_delete(&[("k", Int32, 2)], &[vec![int(10)], vec![null(Int32)]]);
            // Sequence 2: positions apply to data with sequence <= 2 only (d3 keeps row 10).
            let positions: Vec<DataFileEntry> = if format_version >= 3 {
                fx.dvs(&[(&d1, vec![2]), (&d2, vec![0]), (&d3, vec![1])])
            } else {
                vec![fx.pos_delete(&[(&d1, 2), (&d2, 0), (&d3, 1)])]
            };
            // Sequence 3: a two-column key with a NULL component, listed in reverse field order.
            let eq2 = fx.eq_delete(
                &[("v", Utf8, 3), ("k", Int32, 2)],
                &[
                    vec![text("e"), int(50)],
                    vec![text("h"), null(Int32)],
                    vec![text("j"), int(90)],
                ],
            );

            let m1 = fx.manifest(&schema, &unpartitioned, format_version, 1, vec![(1, d1)]);
            let m2 = fx.manifest(&schema, &unpartitioned, format_version, 2, vec![(2, d2)]);
            let mut deletes2 = vec![(2, eq1)];
            deletes2.extend(positions.into_iter().map(|p| (2, p)));
            let md2 = fx.manifest(&schema, &unpartitioned, format_version, 2, deletes2);
            let m3 = fx.manifest(&schema, &unpartitioned, format_version, 3, vec![(3, d3)]);
            let md3 = fx.manifest(&schema, &unpartitioned, format_version, 3, vec![(3, eq2)]);
            let s1 = fx.snapshot(format_version, 1, 1, 0, &[&m1]);
            let s2 = fx.snapshot(format_version, 2, 2, 0, &[&m1, &m2, &md2]);
            let s3 = fx.snapshot(format_version, 3, 3, 0, &[&m1, &m2, &md2, &m3, &md3]);
            fx.publish(
                i32::from(format_version),
                vec![schema],
                vec![unpartitioned],
                vec![s1, s2, s3],
            );

            let ids = |rows: Vec<Vec<ScalarValue>>| -> Vec<i64> {
                rows.into_iter()
                    .map(|r| match r[0] {
                        ScalarValue::Int64(v) => v,
                        ref other => panic!("{other:?}"),
                    })
                    .collect()
            };
            assert_eq!(
                ids(scan(&fx.open(Some(1)), Some(&[0]), &[])),
                [1, 2, 3, 4, 5, 6]
            );
            assert_eq!(
                ids(scan(&fx.open(Some(2)), Some(&[0]), &[])),
                [4, 5, 8],
                "v{format_version}: snapshot 2"
            );

            let src = fx.open(None);
            assert_eq!(
                scan(&src, None, &[]),
                vec![
                    row(4, Some(40), "d"),
                    row(9, None, "i"),
                    row(10, Some(90), "j")
                ],
                "v{format_version}"
            );
            assert_eq!(scan(&src, Some(&[]), &[]).len(), 3);
            let id = || col("id", Int64);
            let k = || col("k", Int32);
            let v = || col("v", Utf8);
            let cases: Vec<ScanCase> = vec![
                (
                    vec![0],
                    vec![],
                    vec![vec![long(4)], vec![long(9)], vec![long(10)]],
                ),
                (vec![0], vec![is_null(k())], vec![vec![long(9)]]),
                (vec![2], vec![k().eq(lit(int(10)))], vec![]),
                (
                    vec![0],
                    vec![id().gte(lit(long(9)))],
                    vec![vec![long(9)], vec![long(10)]],
                ),
                (
                    vec![0, 1],
                    vec![id().lte(lit(long(4)))],
                    vec![vec![long(4), int(40)]],
                ),
                (vec![1], vec![v().eq(lit(text("e")))], vec![]),
                (vec![0], vec![id().eq(lit(long(3)))], vec![]),
                (vec![0], vec![id().eq(lit(long(7)))], vec![]),
                (vec![0], vec![v().eq(lit(text("h")))], vec![]),
                (vec![0], vec![v().eq(lit(text("j")))], vec![vec![long(10)]]),
                (
                    vec![2, 0],
                    vec![k().gte(lit(int(40))), id().lt(lit(long(10)))],
                    vec![vec![text("d"), long(4)]],
                ),
            ];
            for (projection, filters, expected) in cases {
                assert_eq!(
                    scan(&src, Some(&projection), &filters),
                    expected,
                    "v{format_version}: {filters:?} projecting {projection:?}"
                );
            }
        }
    }

    /// Renames, added and dropped columns, a dropped name re-added under a new field ID, and type
    /// promotion (int->long, float->double, decimal widening) whose old files carry bounds in their
    /// stored types. Also checks equality deletes keyed by a promoted and a renamed column.
    #[test]
    fn schema_evolution_resolves_by_field_id_and_prunes_promoted_columns() {
        use DataType::*;
        let mut fx = Fixture::new("evolution");
        let old_cols: [Col; 5] = [
            ("id", Int32, 1),
            ("price", Float32, 2),
            ("amt", Decimal(5, 2), 3),
            ("name", Utf8, 4),
            ("old", Utf8, 5),
        ];
        let dec5 = |v: i128| ScalarValue::Decimal128(v, 5, 2);
        let dec10 = |v: i128| ScalarValue::Decimal128(v, 10, 2);
        let f1 = fx.data(
            &old_cols,
            &[
                vec![
                    int(1),
                    ScalarValue::Float32(1.5),
                    dec5(125),
                    text("a"),
                    text("x"),
                ],
                vec![
                    int(2),
                    ScalarValue::Float32(2.5),
                    dec5(-310),
                    text("b"),
                    text("y"),
                ],
                vec![
                    int(3),
                    ScalarValue::Float32(-0.5),
                    dec5(999),
                    null(Utf8),
                    text("x"),
                ],
            ],
            2,
        );
        let new_cols: [Col; 6] = [
            ("id", Int64, 1),
            ("price", Float64, 2),
            ("amt", Decimal(10, 2), 3),
            ("label", Utf8, 4),
            ("extra", Int32, 6),
            ("old", Utf8, 7),
        ];
        let big = 4_000_000_000i64;
        let f2 = fx.data(
            &new_cols,
            &[
                vec![
                    long(big),
                    double(2.5),
                    dec10(1_234_567_890),
                    text("c"),
                    int(7),
                    text("x"),
                ],
                vec![
                    long(5),
                    null(Float64),
                    null(Decimal(10, 2)),
                    text("a"),
                    null(Int32),
                    text("z"),
                ],
            ],
            2,
        );
        let schema0 = ice_schema(
            0,
            vec![
                ice_field(1, "id", true, "int"),
                ice_field(2, "price", false, "float"),
                ice_field(3, "amt", false, "decimal(5, 2)"),
                ice_field(4, "name", false, "string"),
                ice_field(5, "old", false, "string"),
            ],
        );
        let schema1 = ice_schema(
            1,
            vec![
                ice_field(1, "id", true, "long"),
                ice_field(2, "price", false, "double"),
                ice_field(3, "amt", false, "decimal(10, 2)"),
                ice_field(4, "label", false, "string"),
                ice_field(6, "extra", false, "int"),
                ice_field(7, "old", false, "string"),
            ],
        );
        let unpartitioned = spec(0, &[]);
        let eq_id = fx.eq_delete(&[("id", Int64, 1)], &[vec![long(2)]]);
        let eq_label = fx.eq_delete(&[("label", Utf8, 4)], &[vec![text("a")]]);
        let m1 = fx.manifest(&schema0, &unpartitioned, 2, 1, vec![(1, f1)]);
        let m2 = fx.manifest(&schema1, &unpartitioned, 2, 2, vec![(2, f2)]);
        let md = fx.manifest(
            &schema1,
            &unpartitioned,
            2,
            3,
            vec![(3, eq_id), (3, eq_label)],
        );
        let s1 = fx.snapshot(2, 1, 1, 0, &[&m1]);
        let s2 = fx.snapshot(2, 2, 2, 1, &[&m1, &m2]);
        let s3 = fx.snapshot(2, 3, 3, 1, &[&m1, &m2, &md]);
        fx.publish(
            2,
            vec![schema0, schema1],
            vec![unpartitioned],
            vec![s1, s2, s3],
        );

        let r1 = vec![
            long(1),
            double(1.5),
            dec10(125),
            text("a"),
            null(Int32),
            null(Utf8),
        ];
        let r2 = vec![
            long(2),
            double(2.5),
            dec10(-310),
            text("b"),
            null(Int32),
            null(Utf8),
        ];
        let r3 = vec![
            long(3),
            double(-0.5),
            dec10(999),
            null(Utf8),
            null(Int32),
            null(Utf8),
        ];
        let r4 = vec![
            long(big),
            double(2.5),
            dec10(1_234_567_890),
            text("c"),
            int(7),
            text("x"),
        ];
        let r5 = vec![
            long(5),
            null(Float64),
            null(Decimal(10, 2)),
            text("a"),
            null(Int32),
            text("z"),
        ];
        let src = fx.open(Some(2));
        assert_eq!(
            scan(&src, None, &[]),
            sorted(vec![
                r1.clone(),
                r2.clone(),
                r3.clone(),
                r4.clone(),
                r5.clone()
            ])
        );
        let id = || col("id", Int64);
        let old = || col("old", Utf8);
        let extra = || col("extra", Int32);
        let price = || col("price", Float64);
        let amt = || col("amt", Decimal(10, 2));
        let label = || col("label", Utf8);
        let cases: Vec<(Expr, Vec<&Vec<ScalarValue>>)> = vec![
            (old().eq(lit(text("x"))), vec![&r4]),
            (is_null(old()), vec![&r1, &r2, &r3]),
            (is_null(extra()), vec![&r1, &r2, &r3, &r5]),
            (extra().eq(lit(int(7))), vec![&r4]),
            (id().eq(lit(long(2))), vec![&r2]),
            (id().gt(lit(long(3))), vec![&r4, &r5]),
            (id().gte(lit(long(big))), vec![&r4]),
            (id().lt(lit(long(2))), vec![&r1]),
            (price().eq(lit(double(2.5))), vec![&r2, &r4]),
            (price().lt(lit(double(0.0))), vec![&r3]),
            (price().gt(lit(double(2.0))), vec![&r2, &r4]),
            (amt().eq(lit(dec10(125))), vec![&r1]),
            (amt().lt(lit(dec10(0))), vec![&r2]),
            (amt().gt(lit(dec10(99_999))), vec![&r4]),
            (label().eq(lit(text("a"))), vec![&r1, &r5]),
            (is_null(label()), vec![&r3]),
        ];
        for (filter, expected) in cases {
            let expected = sorted(expected.into_iter().cloned().collect());
            assert_eq!(
                scan(&src, None, std::slice::from_ref(&filter)),
                expected,
                "{filter:?}"
            );
            // The same filter applied while projecting only the key column.
            let keys: Vec<Vec<ScalarValue>> = expected.iter().map(|r| vec![r[0].clone()]).collect();
            assert_eq!(
                scan(&src, Some(&[0]), std::slice::from_ref(&filter)),
                keys,
                "{filter:?} on id"
            );
        }

        // Equality deletes keyed by the promoted id and the renamed label.
        let current = fx.open(None);
        assert_eq!(
            scan(&current, None, &[]),
            sorted(vec![r3.clone(), r4.clone()])
        );
        assert_eq!(
            scan(&current, Some(&[5]), &[old().eq(lit(text("x")))]),
            vec![vec![text("x")]]
        );
        assert_eq!(scan(&current, Some(&[]), &[]).len(), 2);

        // Time travel reads the original types and the dropped column's original values.
        let first = fx.open(Some(1));
        assert_eq!(first.schema().field(0).data_type, Int32);
        assert_eq!(
            scan(
                &first,
                Some(&[0, 4]),
                &[col("old", Utf8).eq(lit(text("x")))]
            ),
            vec![vec![int(1), text("x")], vec![int(3), text("x")]]
        );
        assert_eq!(
            scan(
                &first,
                Some(&[0]),
                &[col("price", Float32).gt(lit(ScalarValue::Float32(2.0)))]
            ),
            vec![vec![int(2)]]
        );
    }

    /// Every transform on boundary values: negative truncation (floor toward -inf) for ints,
    /// strings and decimals, bucket hashes of negative longs, pre-1970 dates and timestamps for
    /// year/month/day/hour, NULL partitions, NaN identity values and two partition specs.
    #[test]
    fn partition_transforms_prune_exactly_on_boundary_values_and_evolved_specs() {
        use DataType::*;
        use goose_ir::BinaryOp::*;
        assert_eq!(murmur3_32(&34i64.to_le_bytes()), 2_017_239_379);

        let mut fx = Fixture::new("transforms");
        let cols: [Col; 7] = [
            ("id", Int64, 1),
            ("n", Int32, 2),
            ("s", Utf8, 3),
            ("d", Date32, 4),
            ("ts", TimestampMicros, 5),
            ("f", Float64, 6),
            ("dec", Decimal(9, 2), 7),
        ];
        let schema = ice_schema(
            0,
            vec![
                ice_field(1, "id", false, "long"),
                ice_field(2, "n", false, "int"),
                ice_field(3, "s", false, "string"),
                ice_field(4, "d", false, "date"),
                ice_field(5, "ts", false, "timestamp"),
                ice_field(6, "f", false, "double"),
                ice_field(7, "dec", false, "decimal(9, 2)"),
            ],
        );
        let spec0 = spec(
            0,
            &[
                (1, 1000, "id_bucket", "bucket[4]"),
                (2, 1001, "n_trunc", "truncate[10]"),
                (3, 1002, "s_trunc", "truncate[3]"),
                (4, 1003, "d_year", "year"),
                (5, 1004, "ts_month", "month"),
                (4, 1005, "d_day", "day"),
                (5, 1006, "ts_hour", "hour"),
                (6, 1007, "f", "identity"),
                (7, 1008, "dec_trunc", "truncate[100]"),
            ],
        );
        let spec1 = spec(1, &[(2, 1009, "n", "identity"), (5, 1010, "ts_day", "day")]);
        let dec = |v: i128| ScalarValue::Decimal128(v, 9, 2);
        let row = |id: Option<i64>,
                   n: Option<i32>,
                   s: Option<&str>,
                   d: Option<i32>,
                   ts: Option<i64>,
                   f: Option<f64>,
                   dv: Option<i128>| {
            vec![
                id.map_or(null(Int64), long),
                n.map_or(null(Int32), int),
                s.map_or(null(Utf8), text),
                d.map_or(null(Date32), ScalarValue::Date32),
                ts.map_or(null(TimestampMicros), ScalarValue::TimestampMicros),
                f.map_or(null(Float64), double),
                dv.map_or(null(Decimal(9, 2)), dec),
            ]
        };
        let spec0_rows = vec![
            row(
                Some(34),
                Some(-1),
                Some("mnopqr"),
                Some(-1),
                Some(-1),
                Some(f64::NAN),
                Some(-1),
            ),
            row(
                Some(-7),
                Some(-10),
                Some("mn"),
                Some(0),
                Some(0),
                Some(1.5),
                Some(-100),
            ),
            row(None, None, None, None, None, None, None),
            row(
                Some(1_000_000),
                Some(9),
                Some("mnp"),
                Some(-365),
                Some(-3_600_000_001),
                Some(-2.0),
                Some(99),
            ),
            row(
                Some(5),
                Some(10),
                Some("zzzz"),
                Some(18_000),
                Some(1_600_000_000_000_000),
                Some(2.0),
                Some(100),
            ),
            row(
                Some(0),
                Some(-11),
                Some(""),
                Some(-1000),
                Some(-400 * MICROS_PER_DAY),
                Some(0.0),
                Some(-101),
            ),
        ];
        let spec1_rows = vec![
            row(
                Some(77),
                Some(3),
                Some("mid"),
                Some(100),
                Some(5_000_000),
                Some(3.0),
                Some(300),
            ),
            row(
                Some(88),
                None,
                Some("x"),
                Some(200),
                None,
                Some(f64::NAN),
                None,
            ),
        ];
        let opt =
            |v: &ScalarValue, f: &dyn Fn(&ScalarValue) -> ScalarValue| (!v.is_null()).then(|| f(v));
        let partition0 = |r: &[ScalarValue]| -> Partition {
            HashMap::from([
                (
                    "id_bucket".into(),
                    opt(&r[0], &|v| match v {
                        ScalarValue::Int64(x) => int(bucket_long(*x, 4)),
                        _ => unreachable!(),
                    }),
                ),
                (
                    "n_trunc".into(),
                    opt(&r[1], &|v| match v {
                        ScalarValue::Int32(x) => int(x - x.rem_euclid(10)),
                        _ => unreachable!(),
                    }),
                ),
                (
                    "s_trunc".into(),
                    opt(&r[2], &|v| match v {
                        ScalarValue::Utf8(x) => text(&x.chars().take(3).collect::<String>()),
                        _ => unreachable!(),
                    }),
                ),
                (
                    "d_year".into(),
                    opt(&r[3], &|v| match v {
                        ScalarValue::Date32(x) => int(civil(*x).0 - 1970),
                        _ => unreachable!(),
                    }),
                ),
                (
                    "ts_month".into(),
                    opt(&r[4], &|v| match v {
                        ScalarValue::TimestampMicros(x) => int(month_of_days(ts_days(*x))),
                        _ => unreachable!(),
                    }),
                ),
                (
                    "d_day".into(),
                    opt(&r[3], &|v| match v {
                        ScalarValue::Date32(x) => ScalarValue::Date32(*x),
                        _ => unreachable!(),
                    }),
                ),
                (
                    "ts_hour".into(),
                    opt(&r[4], &|v| match v {
                        ScalarValue::TimestampMicros(x) => {
                            int(x.div_euclid(MICROS_PER_HOUR) as i32)
                        }
                        _ => unreachable!(),
                    }),
                ),
                ("f".into(), opt(&r[5], &|v| v.clone())),
                (
                    "dec_trunc".into(),
                    opt(&r[6], &|v| match v {
                        ScalarValue::Decimal128(x, ..) => dec(x - x.rem_euclid(100)),
                        _ => unreachable!(),
                    }),
                ),
            ])
        };
        let partition1 = |r: &[ScalarValue]| -> Partition {
            HashMap::from([
                ("n".into(), opt(&r[1], &|v| v.clone())),
                (
                    "ts_day".into(),
                    opt(&r[4], &|v| match v {
                        ScalarValue::TimestampMicros(x) => ScalarValue::Date32(ts_days(*x)),
                        _ => unreachable!(),
                    }),
                ),
            ])
        };
        // Spot-check the reference transforms against hand-computed values.
        let p = partition0(&spec0_rows[0]);
        assert_eq!(p["n_trunc"], Some(int(-10)));
        assert_eq!(p["d_year"], Some(int(-1)));
        assert_eq!(p["ts_month"], Some(int(-1)));
        assert_eq!(p["ts_hour"], Some(int(-1)));
        assert_eq!(p["dec_trunc"], Some(dec(-100)));
        assert_eq!(partition0(&spec0_rows[5])["n_trunc"], Some(int(-20)));
        assert_eq!(partition0(&spec0_rows[5])["dec_trunc"], Some(dec(-200)));

        let mut make = |rows: &[Vec<ScalarValue>], part: &dyn Fn(&[ScalarValue]) -> Partition| {
            rows.iter()
                .map(|r| {
                    let mut entry = fx.data(&cols, std::slice::from_ref(r), 1024);
                    entry.partition = part(r);
                    (1i64, entry)
                })
                .collect::<Vec<_>>()
        };
        let mut files0 = make(&spec0_rows, &partition0);
        let files1 = make(&spec1_rows, &partition1);
        let files0b = files0.split_off(3);
        let ma = fx.manifest(&schema, &spec0, 2, 1, files0);
        let mb = fx.manifest(&schema, &spec0, 2, 1, files0b);
        let mc = fx.manifest(&schema, &spec1, 2, 1, files1);
        let s1 = fx.snapshot(2, 1, 1, 0, &[&ma, &mb, &mc]);
        fx.publish(2, vec![schema], vec![spec0, spec1], vec![s1]);

        let src = fx.open(None);
        let all: Vec<Vec<ScalarValue>> = spec0_rows.iter().chain(&spec1_rows).cloned().collect();
        assert_eq!(scan(&src, None, &[]), sorted(all.clone()));

        let names = ["id", "n", "s", "d", "ts", "f", "dec"];
        let ts = ScalarValue::TimestampMicros;
        let date = ScalarValue::Date32;
        let comparisons: Vec<(usize, goose_ir::BinaryOp, ScalarValue)> = vec![
            (0, Eq, long(34)),
            (0, Eq, long(-7)),
            (0, Eq, long(5)),
            (0, Eq, long(999)),
            (0, Gt, long(0)),
            (0, Lt, long(0)),
            (1, Eq, int(-1)),
            (1, Eq, int(-10)),
            (1, Lt, int(-10)),
            (1, LtEq, int(-10)),
            (1, GtEq, int(9)),
            (1, Eq, int(-11)),
            (1, Gt, int(-1)),
            (1, Eq, int(3)),
            (2, Eq, text("mnopqr")),
            (2, Eq, text("mno")),
            (2, Lt, text("mnp")),
            (2, GtEq, text("mnp")),
            (2, Eq, text("")),
            (2, Gt, text("zzz")),
            (2, Eq, text("mn")),
            (3, Eq, date(-1)),
            (3, Lt, date(0)),
            (3, GtEq, date(0)),
            (3, Eq, date(-365)),
            (3, LtEq, date(-366)),
            (3, Eq, date(18_000)),
            (3, Gt, date(150)),
            (4, Eq, ts(-1)),
            (4, Lt, ts(0)),
            (4, GtEq, ts(0)),
            (4, Eq, ts(-3_600_000_001)),
            (4, Gt, ts(-3_600_000_000)),
            (4, Eq, ts(5_000_000)),
            (4, Lt, ts(-MICROS_PER_DAY)),
            (5, Gt, double(1.0)),
            (5, Lt, double(1.0)),
            (5, Eq, double(2.0)),
            (5, GtEq, double(-2.0)),
            (6, Eq, dec(-1)),
            (6, Lt, dec(0)),
            (6, GtEq, dec(100)),
            (6, Eq, dec(-101)),
            (6, Eq, dec(-100)),
            (6, Gt, dec(99)),
        ];
        for (index, op, literal) in comparisons {
            let column = col(names[index], cols[index].1.clone());
            let filter = goose_ir::binary(column, op, lit(literal.clone()));
            let expected: Vec<Vec<ScalarValue>> = all
                .iter()
                .filter(|r| matches(&r[index], op, &literal))
                .cloned()
                .collect();
            assert_eq!(
                scan(&src, None, std::slice::from_ref(&filter)),
                sorted(expected),
                "{filter:?}"
            );
        }
        for (index, name) in names.iter().enumerate() {
            let filter = is_null(col(name, cols[index].1.clone()));
            let expected: Vec<Vec<ScalarValue>> =
                all.iter().filter(|r| r[index].is_null()).cloned().collect();
            assert_eq!(
                scan(&src, Some(&[index]), std::slice::from_ref(&filter)).len(),
                expected.len(),
                "{filter:?}"
            );
        }
    }

    #[test]
    fn multi_source_v3_partition_is_readable_without_pruning_or_writes() {
        let mut fx = Fixture::new("multi-source");
        let schema = ice_schema(
            0,
            vec![
                ice_field(1, "x", false, "int"),
                ice_field(2, "y", false, "int"),
            ],
        );
        let multi: PartitionSpec = serde_json::from_value(serde_json::json!({
            "spec-id":0, "fields":[
                {"source-ids":[1,2], "field-id":1000, "name":"pair", "transform":"custom_pair"}
            ]
        }))
        .unwrap();
        let mut data = fx.data(
            &[("x", DataType::Int32, 1), ("y", DataType::Int32, 2)],
            &[vec![int(7), int(9)]],
            1024,
        );
        data.partition.insert("pair".into(), None);
        let manifest = fx.manifest(&schema, &multi, 3, 1, vec![(1, data)]);
        let snapshot = fx.snapshot(3, 1, 1, 0, &[&manifest]);
        fx.publish(3, vec![schema], vec![multi], vec![snapshot]);
        let src = fx.open(None);
        assert_eq!(src.try_data_files().unwrap()[0].partition["pair"], None);
        let filter = col("x", DataType::Int32).eq(lit(int(7)));
        assert_eq!(scan(&src, None, &[filter]), [vec![int(7), int(9)]]);
        assert!(src.writable_options().unwrap().is_none());
        for mode in [SinkWriteMode::Append, SinkWriteMode::Overwrite] {
            let mut config = SinkConfig::new(&fx.dir);
            config.format = SinkFormat::Iceberg;
            config.write_mode = mode;
            let error = commit_sink(&config, src.schema(), vec![]).unwrap_err();
            assert!(
                error.message.contains("unsupported Iceberg partition spec"),
                "{error}"
            );
        }
    }

    #[test]
    fn compaction_rejects_a_historical_unknown_transform_with_a_writable_active_spec() {
        let mut fx = Fixture::new("unknown-history");
        let schema = ice_schema(0, vec![ice_field(1, "id", true, "int")]);
        let historical = spec(0, &[(1, 1000, "old_part", "unknown[3]")]);
        let active = spec(1, &[(1, 1001, "id_bucket", "bucket[8]")]);
        let mut data = fx.data(&[("id", DataType::Int32, 1)], &[vec![int(7)]], 1024);
        data.partition.insert("old_part".into(), None);
        let manifest = fx.manifest(&schema, &historical, 2, 1, vec![(1, data)]);
        let snapshot = fx.snapshot(2, 1, 1, 0, &[&manifest]);
        fx.publish(2, vec![schema], vec![historical, active], vec![snapshot]);
        let src = fx.open(None);
        assert_eq!(
            src.write_options()
                .unwrap()
                .iceberg_base_spec
                .as_ref()
                .map(|s| s.spec_id),
            Some(1)
        );
        assert_eq!(scan(&src, None, &[]), [vec![int(7)]]);
        let config = goose_lakehouse::DataCompactionConfig {
            force_rewrite_all: true,
            ..Default::default()
        };
        let error = goose_lakehouse::plan_data_compaction(&fx.dir, &config).unwrap_err();
        assert!(
            error
                .message
                .contains("unsupported Iceberg partition spec 0"),
            "{error}"
        );
        assert_eq!(current_version(&fx.dir), 1);
    }

    #[test]
    fn forced_compaction_rejects_a_nested_payload_at_every_stage() {
        let mut fx = Fixture::new("nested-compaction");
        let clock = ice_field(3, "clock", true, "time");
        let payload = IcebergField {
            doc: None,
            id: 1,
            name: "payload".into(),
            required: true,
            ty: serde_json::from_value(serde_json::json!({
                "type": "struct", "fields": [ice_field(2, "n", true, "long")]
            }))
            .unwrap(),
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        };
        let nested = ice_schema(0, vec![clock.clone(), payload]);
        let layout = spec(0, &[(3, 1000, "clock_bucket", "bucket[8]")]);
        let (path, uri) = fx.next_path("data", "parquet");
        super::parquet_files::write_clock_with_payload(&path, 123);
        let mut data = empty_entry(0, uri, 1, std::fs::metadata(path).unwrap().len() as i64);
        data.partition
            .insert("clock_bucket".into(), Some(int(bucket_long(123, 8))));
        let manifest = fx.manifest(&nested, &layout, 2, 1, vec![(1, data)]);
        let snapshot = fx.snapshot(2, 1, 1, 0, &[&manifest]);

        // Stage a real output while the current schema omits the historical struct.
        let flat = ice_schema(1, vec![clock]);
        fx.publish(2, vec![nested, flat], vec![layout], vec![snapshot]);
        let config = goose_lakehouse::DataCompactionConfig {
            force_rewrite_all: true,
            ..Default::default()
        };
        let mut plan = goose_lakehouse::plan_data_compaction(&fx.dir, &config).unwrap();
        assert_eq!(plan.groups.len(), 1);
        let staged = compaction_task(&plan, &plan.groups[0], &config);
        let output = goose_lakehouse::execute_compaction_group(&staged).unwrap();
        assert_eq!(output.rows_written, 1);

        // Restore the struct and pin the plan to this version so commit reaches schema validation.
        let mut metadata = IcebergTableMetadata::load_from_table_dir(&fx.dir).unwrap();
        metadata.current_schema_id = 0;
        publish_metadata(&fx.dir, &metadata);
        plan.base_metadata_version = current_version(&fx.dir);
        let task = compaction_task(&plan, &plan.groups[0], &config);
        let artifacts = || {
            ["data", "metadata"]
                .into_iter()
                .flat_map(|dir| std::fs::read_dir(fx.dir.join(dir)).unwrap())
                .map(|entry| entry.unwrap().path())
                .collect::<BTreeSet<_>>()
        };
        let before = artifacts();
        // Stale flat-staged output must still be rejected when committed against the restored
        // nested schema, while fresh Parquet compaction succeeds and preserves the typed struct.
        let stale_err = goose_lakehouse::commit_data_compaction(&plan, vec![output]).unwrap_err();
        assert!(
            matches!(
                stale_err.code,
                goose_ir::ErrorCode::CasConflict
                    | goose_ir::ErrorCode::DataCorruption
                    | goose_ir::ErrorCode::Internal
            ),
            "{stale_err}"
        );
        assert!(!staged.staging_dir.exists());
        assert_eq!(artifacts(), before);

        let nested_plan = goose_lakehouse::plan_data_compaction(&fx.dir, &config).unwrap();
        assert_eq!(nested_plan.groups.len(), 1);
        let nested_task = compaction_task(&nested_plan, &nested_plan.groups[0], &config);
        let nested_out = goose_lakehouse::execute_compaction_group(&nested_task).unwrap();
        assert_eq!(nested_out.rows_written, 1);
        let report =
            goose_lakehouse::commit_data_compaction(&nested_plan, vec![nested_out]).unwrap();
        assert_eq!(report.files_rewritten, 1);
        assert!(!task.staging_dir.exists());

        let after = IcebergTableMetadata::load_from_table_dir(&fx.dir).unwrap();
        assert_eq!(after.snapshots.len(), 2);
        let payload = goose_ir::variant::parse_json(r#"{"n":7}"#).unwrap();
        assert_eq!(
            scan(&fx.open(None), None, &[]),
            [vec![long(123), ScalarValue::Variant(payload)]]
        );

        // `.goose` data format still rejects nested Iceberg compaction fail-closed.
        let mut goose_meta = IcebergTableMetadata::load_from_table_dir(&fx.dir).unwrap();
        goose_meta
            .properties
            .insert("write.format.default".into(), "goose".into());
        publish_metadata(&fx.dir, &goose_meta);
        let goose_err = goose_lakehouse::plan_data_compaction(&fx.dir, &config).unwrap_err();
        assert_eq!(goose_err.code, goose_ir::ErrorCode::InvalidSql);
        assert!(
            goose_err
                .message
                .contains("nested Iceberg column 'payload'"),
            "{goose_err}"
        );
    }

    #[test]
    fn rewriting_promoted_truncate_partitions_keeps_negative_matches() {
        let mut fx = Fixture::new("rewrite-promoted-truncate");
        let original = ice_schema(0, vec![ice_field(1, "id", true, "int")]);
        let promoted = ice_schema(1, vec![ice_field(1, "id", true, "long")]);
        let layout = spec(0, &[(1, 1000, "part", "truncate[10]")]);
        let mut old = fx.data(&[("id", DataType::Int32, 1)], &[vec![int(101)]], 1024);
        old.partition.insert("part".into(), Some(int(100)));
        let first = fx.manifest(&original, &layout, 2, 1, vec![(1, old)]);
        let files = [(-7, -10), (201, 200)]
            .into_iter()
            .map(|(id, part)| {
                let mut file = fx.data(&[("id", DataType::Int64, 1)], &[vec![long(id)]], 1024);
                file.partition.insert("part".into(), Some(long(part)));
                (2, file)
            })
            .collect();
        let second = fx.manifest(&promoted, &layout, 2, 2, files);
        let before = fx.snapshot(2, 1, 1, 0, &[&first]);
        let after = fx.snapshot(2, 2, 2, 1, &[&first, &second]);
        fx.publish(
            2,
            vec![original, promoted],
            vec![layout],
            vec![before, after],
        );

        let report = goose_lakehouse::rewrite_manifests(&fx.dir, 1 << 20).unwrap();
        assert!(report.committed);
        assert_eq!(report.manifests_after, 1);
        let src = fx.open(None);
        let filter = col("id", DataType::Int64).eq(lit(long(-7)));
        assert_eq!(scan(&src, None, &[filter]), [vec![long(-7)]]);
        let mut parts: Vec<_> = src
            .try_data_files()
            .unwrap()
            .into_iter()
            .map(|file| file.partition["part"].clone().unwrap())
            .collect();
        parts.sort();
        assert_eq!(parts, [long(-10), long(100), long(200)]);
    }

    /// Identity partitions on a promoted column: delete files written after the promotion record
    /// the partition in the wider type, and must still apply to older data files.
    #[test]
    fn deletes_match_partitions_recorded_before_type_promotion() {
        use DataType::*;
        let cases: [(&str, &str, DataType, ScalarValue, DataType, ScalarValue); 3] = [
            ("int", "long", Int32, int(5), Int64, long(5)),
            (
                "float",
                "double",
                Float32,
                ScalarValue::Float32(1.5),
                Float64,
                double(1.5),
            ),
            (
                "decimal(5, 2)",
                "decimal(10, 2)",
                Decimal(5, 2),
                ScalarValue::Decimal128(125, 5, 2),
                Decimal(10, 2),
                ScalarValue::Decimal128(125, 10, 2),
            ),
        ];
        for (old_ty, new_ty, old_dt, old_value, new_dt, new_value) in cases {
            let mut fx = Fixture::new("promoted-partition");
            let schema0 = ice_schema(
                0,
                vec![
                    ice_field(1, "id", true, "long"),
                    ice_field(2, "p", false, old_ty),
                ],
            );
            let schema1 = ice_schema(
                1,
                vec![
                    ice_field(1, "id", true, "long"),
                    ice_field(2, "p", false, new_ty),
                ],
            );
            let identity = spec(0, &[(2, 1000, "p", "identity")]);
            let mut data = fx.data(
                &[("id", Int64, 1), ("p", old_dt.clone(), 2)],
                &[
                    vec![long(1), old_value.clone()],
                    vec![long(2), old_value.clone()],
                    vec![long(3), old_value.clone()],
                ],
                1024,
            );
            data.partition = HashMap::from([("p".into(), Some(old_value.clone()))]);
            let mut pos = fx.pos_delete(&[(&data, 0)]);
            pos.partition = HashMap::from([("p".into(), Some(new_value.clone()))]);
            let mut eq = fx.eq_delete(&[("id", Int64, 1)], &[vec![long(2)]]);
            eq.partition = HashMap::from([("p".into(), Some(new_value.clone()))]);
            let m1 = fx.manifest(&schema0, &identity, 2, 1, vec![(1, data)]);
            let m2 = fx.manifest(&schema1, &identity, 2, 2, vec![(2, pos), (2, eq)]);
            let s1 = fx.snapshot(2, 1, 1, 0, &[&m1]);
            let s2 = fx.snapshot(2, 2, 2, 1, &[&m1, &m2]);
            fx.publish(2, vec![schema0, schema1], vec![identity], vec![s1, s2]);

            let src = fx.open(None);
            assert_eq!(src.schema().field(1).data_type, new_dt);
            assert_eq!(
                scan(&src, None, &[]),
                vec![vec![long(3), new_value.clone()]],
                "{old_ty}"
            );
            assert_eq!(
                scan(
                    &src,
                    Some(&[0]),
                    &[col("p", new_dt.clone()).eq(lit(new_value.clone()))]
                ),
                vec![vec![long(3)]],
                "{old_ty} filtered"
            );
            assert_eq!(scan(&fx.open(Some(1)), Some(&[0]), &[]).len(), 3);

            // Compaction sees the same deletes, absorbs them and keeps the survivor.
            compact_all(&fx.dir);
            let compacted = fx.open(None);
            assert_eq!(compacted.delete_file_count(), 0, "{old_ty}");
            assert_eq!(
                scan(&compacted, None, &[]),
                vec![vec![long(3), new_value]],
                "{old_ty}"
            );
        }
    }

    /// Equality deletes from a spec whose fields are all `void` are global; partitioned equality
    /// deletes apply only within the same spec and partition.
    #[test]
    fn equality_delete_scope_follows_the_delete_partition_spec() {
        use DataType::*;
        let mut fx = Fixture::new("eq-scope");
        let schema = ice_schema(
            0,
            vec![
                ice_field(1, "id", true, "long"),
                ice_field(2, "p", false, "int"),
            ],
        );
        let identity = spec(0, &[(2, 1000, "p", "identity")]);
        let void = spec(1, &[(2, 1000, "p", "void")]);
        let other = spec(2, &[(2, 1001, "p2", "identity")]);
        let rows: Vec<Vec<ScalarValue>> = (1..=4).map(|id| vec![long(id), int(5)]).collect();
        let mut data = fx.data(&[("id", Int64, 1), ("p", Int32, 2)], &rows, 1024);
        data.partition = HashMap::from([("p".into(), Some(int(5)))]);
        let key = |fx: &mut Fixture, id: i64, partition: (&str, Option<ScalarValue>)| {
            let mut eq = fx.eq_delete(&[("id", Int64, 1)], &[vec![long(id)]]);
            eq.partition = HashMap::from([(partition.0.to_string(), partition.1)]);
            eq
        };
        let global = key(&mut fx, 1, ("p", None));
        let elsewhere = key(&mut fx, 2, ("p", Some(int(6))));
        let other_spec = key(&mut fx, 3, ("p2", Some(int(5))));
        let same = key(&mut fx, 4, ("p", Some(int(5))));
        let m_data = fx.manifest(&schema, &identity, 2, 1, vec![(1, data)]);
        let m_void = fx.manifest(&schema, &void, 2, 2, vec![(2, global)]);
        let m_identity = fx.manifest(&schema, &identity, 2, 2, vec![(2, elsewhere), (2, same)]);
        let m_other = fx.manifest(&schema, &other, 2, 2, vec![(2, other_spec)]);
        let s1 = fx.snapshot(2, 1, 1, 0, &[&m_data]);
        let s2 = fx.snapshot(2, 2, 2, 0, &[&m_data, &m_void, &m_identity, &m_other]);
        fx.publish(2, vec![schema], vec![identity, void, other], vec![s1, s2]);

        let src = fx.open(None);
        assert_eq!(
            scan(&src, Some(&[0]), &[]),
            vec![vec![long(2)], vec![long(3)]]
        );
        assert_eq!(
            scan(&src, Some(&[0]), &[col("p", Int32).eq(lit(int(5)))]),
            vec![vec![long(2)], vec![long(3)]]
        );
        assert_eq!(scan(&fx.open(Some(1)), Some(&[0]), &[]).len(), 4);
    }

    /// Overwriting an externally created table whose column types use the spaced decimal form or
    /// `timestamptz` keeps the staged files' field IDs consistent with the committed schema.
    #[test]
    fn overwrite_of_external_table_with_equivalent_type_spellings_keeps_field_ids() {
        use DataType::*;
        let mut fx = Fixture::new("external-overwrite");
        let schema = ice_schema(
            0,
            vec![
                ice_field(1, "id", false, "long"),
                ice_field(2, "amt", false, "decimal(10, 2)"),
                ice_field(3, "ts", false, "timestamptz"),
            ],
        );
        let unpartitioned = spec(0, &[]);
        let old = fx.data(
            &[
                ("id", Int64, 1),
                ("amt", Decimal(10, 2), 2),
                ("ts", TimestampMicros, 3),
            ],
            &[vec![
                long(1),
                ScalarValue::Decimal128(100, 10, 2),
                ScalarValue::TimestampMicros(-1),
            ]],
            1024,
        );
        let m1 = fx.manifest(&schema, &unpartitioned, 2, 1, vec![(1, old)]);
        let s1 = fx.snapshot(2, 1, 1, 0, &[&m1]);
        fx.publish(2, vec![schema], vec![unpartitioned], vec![s1]);

        let ir = Arc::new(Schema::new(vec![
            Field::new("id", Int64, true),
            Field::new("amt", Decimal(10, 2), true),
            Field::new("ts", TimestampMicros, true),
        ]));
        let rows = vec![
            vec![
                long(2),
                ScalarValue::Decimal128(-250, 10, 2),
                ScalarValue::TimestampMicros(7),
            ],
            vec![
                long(3),
                null(Decimal(10, 2)),
                ScalarValue::TimestampMicros(-86_400_000_001),
            ],
        ];
        sink_write(&fx.dir, &ir, &rows, SinkWriteMode::Overwrite, &[], 2);
        let src = fx.open(None);
        assert_eq!(scan(&src, None, &[]), rows);
        assert_eq!(
            scan(
                &src,
                Some(&[0]),
                &[col("amt", Decimal(10, 2)).lt(lit(ScalarValue::Decimal128(0, 10, 2)))]
            ),
            vec![vec![long(2)]]
        );
        assert_eq!(
            scan(&fx.open(Some(1)), None, &[]),
            vec![vec![
                long(1),
                ScalarValue::Decimal128(100, 10, 2),
                ScalarValue::TimestampMicros(-1)
            ]]
        );
        // Appending with the same schema reuses the external IDs as well.
        let more = vec![vec![
            long(4),
            ScalarValue::Decimal128(1, 10, 2),
            ScalarValue::TimestampMicros(0),
        ]];
        sink_write(&fx.dir, &ir, &more, SinkWriteMode::Append, &[], 2);
        assert_eq!(scan(&fx.open(None), None, &[]).len(), 3);

        // An overwrite that adds a column evolves the schema and keeps the external spellings.
        let wider = Arc::new(Schema::new(vec![
            Field::new("id", Int64, true),
            Field::new("amt", Decimal(10, 2), true),
            Field::new("ts", TimestampMicros, true),
            Field::new("note", Utf8, true),
        ]));
        let evolved = vec![vec![
            long(5),
            ScalarValue::Decimal128(-1, 10, 2),
            ScalarValue::TimestampMicros(-5),
            text("n"),
        ]];
        sink_write(&fx.dir, &wider, &evolved, SinkWriteMode::Overwrite, &[], 2);
        let src = fx.open(None);
        assert_eq!(src.field_ids(), [1, 2, 3, 4]);
        assert_eq!(scan(&src, None, &[]), evolved);
        let meta = IcebergTableMetadata::load_from_table_dir(&fx.dir).unwrap();
        let types: Vec<String> = meta
            .current_schema()
            .unwrap()
            .fields
            .iter()
            .map(|f| f.ty.as_str().to_string())
            .collect();
        assert_eq!(types, ["long", "decimal(10, 2)", "timestamptz", "string"]);
    }

    fn sink_write(
        dir: &Path,
        schema: &Arc<Schema>,
        rows: &[Vec<ScalarValue>],
        mode: SinkWriteMode,
        partition_by: &[&str],
        format_version: u8,
    ) {
        let mut cfg = SinkConfig::new(dir);
        cfg.format = SinkFormat::Iceberg;
        cfg.write_mode = mode;
        cfg.format_version = format_version;
        cfg.partition_by = partition_by.iter().map(|s| s.to_string()).collect();
        let staging = staging_dir_for(dir, &goose_io::new_run_id());
        let mut writer =
            DriverSinkWriter::new(cfg.clone(), (**schema).clone(), &staging, 0, 0).unwrap();
        if !rows.is_empty() {
            writer.write_batch(&batch(schema, rows)).unwrap();
        }
        let outcome = writer.finish().unwrap();
        commit_sink(&cfg, schema, vec![outcome]).unwrap();
    }

    /// Adds a snapshot with an equality delete and a position delete (Parquet in v2, a deletion
    /// vector in v3) to a table written by the sink, as an external engine would.
    fn commit_external_deletes(dir: &Path, delete_id: i64, delete_only_row_of: &str) {
        let mut meta = IcebergTableMetadata::load_from_table_dir(dir).unwrap();
        let fv = meta.format_version as u8;
        let schema = meta.current_schema().unwrap().clone();
        let spec = meta.active_partition_spec().unwrap().unwrap().clone();
        let id_field = schema.fields.iter().find(|f| f.name == "id").unwrap().id;
        let parent = meta.current_snapshot_id.unwrap();
        let parent_snapshot = meta
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == parent)
            .unwrap()
            .clone();
        let src = IcebergTableSource::open("t", dir, None).unwrap();
        let files = src.data_files();
        let region = |f: &DataFileEntry| f.partition.get("region").cloned().flatten();
        let target = files
            .iter()
            .find(|f| region(f) == Some(text(delete_only_row_of)))
            .unwrap()
            .clone();
        assert_eq!(target.record_count, 1);

        let mut fx = Fixture {
            dir: dir.to_path_buf(),
            uri: meta.location.clone(),
            files: 9000,
            owned: false,
        };
        let seq = meta.last_sequence_number + 1;
        // The fixture also uses this ID as a timestamp offset.
        let snapshot_id = (1..)
            .find(|id| meta.snapshots.iter().all(|s| s.snapshot_id != *id))
            .unwrap();
        let mut deletes = Vec::new();
        for region_value in files
            .iter()
            .filter_map(region)
            .collect::<std::collections::BTreeSet<_>>()
        {
            let mut eq = fx.eq_delete(
                &[("id", DataType::Int64, id_field)],
                &[vec![long(delete_id)]],
            );
            eq.partition = HashMap::from([("region".into(), Some(region_value))]);
            deletes.push((seq, eq));
        }
        let mut position = if fv >= 3 {
            fx.dvs(&[(&target, vec![0])]).pop().unwrap()
        } else {
            fx.pos_delete(&[(&target, 0)])
        };
        position.partition = target.partition.clone();
        deletes.push((seq, position));
        let delete_manifest = fx.manifest(&schema, &spec, fv, snapshot_id, deletes);
        let ml_path = resolve_iceberg_path_with_location(
            dir,
            Some(&meta.location),
            &parent_snapshot.manifest_list,
        );
        let mut manifests = read_manifest_list(&ml_path).unwrap();
        manifests.push(delete_manifest);
        let refs: Vec<&ManifestListEntry> = manifests.iter().collect();
        let mut snapshot = fx.snapshot(fv, snapshot_id, seq, schema.schema_id, &refs);
        snapshot.parent_snapshot_id = Some(parent);
        snapshot.summary.insert("operation".into(), "delete".into());
        meta.snapshots.push(snapshot);
        meta.current_snapshot_id = Some(snapshot_id);
        meta.last_sequence_number = seq;
        publish_metadata(dir, &meta);
    }

    fn compaction_task(
        plan: &DataCompactionPlan,
        group: &CompactionGroupPlan,
        cfg: &goose_lakehouse::DataCompactionConfig,
    ) -> goose_lakehouse::CompactionGroupTask {
        let run_id = goose_io::new_run_id();
        goose_lakehouse::CompactionGroupTask {
            table_dir: plan.table_dir.clone(),
            table_location: None,
            base_metadata_location: None,
            storage_credentials: Vec::new(),
            base_snapshot_id: plan.base_snapshot_id,
            group_id: group.group_id,
            partition_spec_id: group.partition_spec_id,
            input_file_paths: group.input_file_paths.clone(),
            target_file_size_bytes: cfg.target_file_size_bytes,
            sort_by: cfg.sort_by.clone(),
            encoder: cfg.encoder.clone(),
            staging_dir: staging_dir_for(&plan.table_dir, &run_id),
            run_id,
            worker_id: 0,
        }
    }

    fn compact_all(dir: &Path) {
        let cfg = goose_lakehouse::DataCompactionConfig {
            target_file_size_bytes: 1 << 20,
            force_rewrite_all: true,
            min_input_files: 1,
            ..Default::default()
        };
        let plan = goose_lakehouse::plan_data_compaction(dir, &cfg).unwrap();
        let outputs = plan
            .groups
            .iter()
            .map(|group| {
                let task = compaction_task(&plan, group, &cfg);
                goose_lakehouse::execute_compaction_group(&task).unwrap()
            })
            .collect();
        goose_lakehouse::commit_data_compaction(&plan, outputs).unwrap();
    }

    /// Empty create, append, append, overwrite, external delete and compaction, then an empty
    /// overwrite. Every snapshot stays readable through time travel with the rows it committed.
    #[test]
    fn append_overwrite_delete_compact_cycle_preserves_every_snapshot() {
        use DataType::*;
        for format_version in [2u8, 3] {
            let root = crate::common::TestDir::new("iceberg-lifecycle");
            let dir = root.join("table");
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", Int64, false),
                Field::new("region", Utf8, true),
                Field::new("amount", Float64, true),
            ]));
            let row = |id: i64, region: Option<&str>| {
                vec![
                    long(id),
                    region.map_or(null(Utf8), text),
                    double(id as f64 / 4.0),
                ]
            };
            let ids = |rows: Vec<Vec<ScalarValue>>| -> Vec<i64> {
                rows.iter()
                    .map(|r| match r[0] {
                        ScalarValue::Int64(v) => v,
                        ref other => panic!("{other:?}"),
                    })
                    .collect()
            };
            let mut history: Vec<Vec<i64>> = Vec::new();
            let mode = |m| (m, format_version);

            let (m, fv) = mode(SinkWriteMode::Overwrite);
            sink_write(&dir, &schema, &[], m, &["region"], fv);
            history.push(vec![]);
            let (m, fv) = mode(SinkWriteMode::Append);
            sink_write(
                &dir,
                &schema,
                &[
                    row(1, Some("us")),
                    row(2, Some("eu")),
                    row(3, None),
                    row(4, Some("us")),
                ],
                m,
                &["region"],
                fv,
            );
            history.push(vec![1, 2, 3, 4]);
            sink_write(
                &dir,
                &schema,
                &[row(5, Some("eu")), row(6, None)],
                m,
                &["region"],
                fv,
            );
            history.push(vec![1, 2, 3, 4, 5, 6]);
            let (m, fv) = mode(SinkWriteMode::Overwrite);
            sink_write(
                &dir,
                &schema,
                &[
                    row(10, Some("us")),
                    row(11, Some("us")),
                    row(12, Some("eu")),
                    row(13, None),
                ],
                m,
                &["region"],
                fv,
            );
            history.push(vec![10, 11, 12, 13]);
            commit_external_deletes(&dir, 11, "eu");
            history.push(vec![10, 13]);

            let src = IcebergTableSource::open("t", &dir, None).unwrap();
            let region = || col("region", Utf8);
            assert_eq!(
                ids(scan(&src, Some(&[0]), &[region().eq(lit(text("us")))])),
                [10]
            );
            assert_eq!(
                ids(scan(&src, Some(&[0]), &[region().eq(lit(text("eu")))])),
                Vec::<i64>::new()
            );
            assert_eq!(ids(scan(&src, Some(&[0]), &[is_null(region())])), [13]);
            assert_eq!(
                ids(scan(
                    &src,
                    Some(&[0]),
                    &[col("id", Int64).eq(lit(long(11)))]
                )),
                Vec::<i64>::new()
            );

            // A key deleted by an equality delete can be inserted again by a later commit.
            let (m, fv) = mode(SinkWriteMode::Append);
            sink_write(&dir, &schema, &[row(11, Some("us"))], m, &["region"], fv);
            history.push(vec![10, 11, 13]);
            let reinserted = IcebergTableSource::open("t", &dir, None).unwrap();
            assert_eq!(
                ids(scan(
                    &reinserted,
                    Some(&[0]),
                    &[region().eq(lit(text("us")))]
                )),
                [10, 11]
            );

            compact_all(&dir);
            history.push(vec![10, 11, 13]);
            let compacted = IcebergTableSource::open("t", &dir, None).unwrap();
            assert_eq!(compacted.delete_file_count(), 0, "v{format_version}");
            assert_eq!(
                ids(scan(&compacted, Some(&[0]), &[is_null(region())])),
                [13]
            );

            let (m, fv) = mode(SinkWriteMode::Overwrite);
            sink_write(&dir, &schema, &[], m, &["region"], fv);
            history.push(vec![]);
            let latest = IcebergTableSource::open("t", &dir, None).unwrap();
            assert!(scan(&latest, None, &[col("id", Int64).gt(lit(long(0)))]).is_empty());

            let snapshots: Vec<i64> = latest.snapshots().iter().map(|s| s.snapshot_id).collect();
            assert_eq!(snapshots.len(), history.len(), "v{format_version}");
            for (snapshot, expected) in snapshots.iter().zip(&history) {
                let at = IcebergTableSource::open("t", &dir, Some(*snapshot)).unwrap();
                assert_eq!(
                    &ids(scan(&at, None, &[])),
                    expected,
                    "v{format_version} snapshot {snapshot}"
                );
                assert_eq!(scan(&at, Some(&[]), &[]).len(), expected.len());
            }
        }
    }
}
