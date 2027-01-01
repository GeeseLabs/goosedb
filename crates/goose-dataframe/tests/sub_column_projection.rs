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

//! End-to-end SQL optimization, `EXPLAIN`, fallback execution, vectorized fusion, and native
//! zero-payload-I/O scan tests for closed sub-column projections (`Full`, `ByteLen`, `CharLen`,
//! `IsValid`).

use std::any::Any;
use std::sync::Arc;
use std::sync::Mutex;

use goose_ir::BinaryOp;
use goose_ir::ColumnProjection;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::ScanField;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;
use goose_vector::ScanPlanRequest;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::eval_sub_column;
use goose_vector::source::TableStorage;

/// Thin wrapper over [`MemoryTableSource`] that advertises sub-column capability while leaving
/// `supports_native_sub_column_scan() == false` to exercise the default
/// [`goose_vector::SubColumnFallbackTableSource`] path end-to-end.
struct FallbackSubColumnSource {
    inner: Arc<MemoryTableSource>,
}

impl TableSource for FallbackSubColumnSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn storage(&self) -> TableStorage<'_> {
        self.inner.storage()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn supports_sub_column_projection(&self, col: usize, projection: ColumnProjection) -> bool {
        let Some(field) = self.inner.schema().fields.get(col) else {
            return false;
        };
        projection.output_type(&field.data_type).is_some()
    }

    fn plan_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn plan_local_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(ScanMorsels, ScanPlanStats), IoError> {
        self.inner.plan_local_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.inner.read_morsel(morsel, batch_size)
    }
}

type RecordedPlans = Arc<Mutex<Vec<Vec<(usize, ColumnProjection)>>>>;

/// Mock native sub-column [`TableSource`] that rejects `ColumnProjection::Full` on protected
/// string columns, evaluates simple `col > 0` filters natively inside the scan, and records every
/// planned [`ScanField`] to prove zero full-payload I/O.
struct MockNativeSubColumnSource {
    name: String,
    schema: Arc<Schema>,
    batch: RowVector,
    forbid_full_cols: Vec<usize>,
    recorded_plans: RecordedPlans,
}

#[derive(Debug)]
struct MockNativeMorsel {
    batch: RowVector,
}

impl goose_vector::CustomMorsel for MockNativeMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.batch.num_rows
    }
}

impl MockNativeSubColumnSource {
    fn is_supported_gt_zero_filter(expr: &Expr) -> Option<String> {
        let Expr::BinaryExpr {
            left,
            op: BinaryOp::Gt,
            right,
            ..
        } = expr
        else {
            return None;
        };
        let Expr::Column { name, .. } = left.as_ref() else {
            return None;
        };
        matches!(right.as_ref(), Expr::Literal(ScalarValue::Int32(0))).then(|| name.clone())
    }

    fn build_native_batch(&self, req: &ScanPlanRequest<'_>) -> exn::Result<RowVector, IoError> {
        let fields: Vec<ScanField> = if let Some(sfs) = req.scan_fields {
            sfs.to_vec()
        } else {
            let indices: Vec<usize> = match req.projection {
                Some(p) => p.to_vec(),
                None => (0..self.schema.len()).collect(),
            };
            indices
                .into_iter()
                .map(|col| ScanField {
                    col,
                    projection: ColumnProjection::Full,
                    id: self.schema.field(col).id,
                })
                .collect()
        };

        self.recorded_plans
            .lock()
            .unwrap()
            .push(fields.iter().map(|sf| (sf.col, sf.projection)).collect());

        for sf in &fields {
            if sf.projection == ColumnProjection::Full && self.forbid_full_cols.contains(&sf.col) {
                exn::bail!(IoError::internal(format!(
                    "MockNativeSubColumnSource unexpectedly requested Full payload for col {}",
                    sf.col
                )));
            }
        }

        let mut out_fields = Vec::with_capacity(fields.len());
        let mut out_cols = Vec::with_capacity(fields.len());
        for sf in &fields {
            let base_field = self.schema.field(sf.col);
            out_fields.push(
                sf.projection
                    .field_for(base_field, &self.name, sf.id)
                    .map_err(|e| IoError::internal(e.to_string()))?,
            );
            out_cols.push(eval_sub_column(self.batch.column(sf.col), sf.projection)?);
        }
        let out_schema = Arc::new(Schema::new(out_fields));

        // Apply any supported `derived_col > 0` filters natively inside the scan.
        let mut keep = vec![true; self.batch.num_rows];
        for filter in req.filters {
            if let Some(col_name) = Self::is_supported_gt_zero_filter(filter)
                && let Some(slot) = out_schema.index_of(&col_name)
            {
                let col = &out_cols[slot];
                for (row, keep_row) in keep.iter_mut().enumerate() {
                    if !*keep_row {
                        continue;
                    }
                    let pass = match col.get_scalar(row) {
                        ScalarValue::Int32(v) => v > 0,
                        _ => false,
                    };
                    *keep_row = pass;
                }
            }
        }

        let kept = keep.iter().filter(|&&k| k).count();
        let mut bm = MutableBitmap::with_capacity(self.batch.num_rows);
        for &k in &keep {
            bm.push(k);
        }
        let sel = goose_vector::SelectivityVector::from_bitmap(bm.freeze());
        let mut batch = RowVector::new_with_rows(out_schema, out_cols, self.batch.num_rows)
            .map_err(IoError::from_vector)?;
        if kept < self.batch.num_rows {
            batch = batch.with_selection(sel);
        }
        Ok(batch)
    }
}

impl TableSource for MockNativeSubColumnSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        None
    }

    fn supports_sub_column_projection(&self, col: usize, projection: ColumnProjection) -> bool {
        let Some(field) = self.schema.fields.get(col) else {
            return false;
        };
        projection.output_type(&field.data_type).is_some()
    }

    fn supports_native_sub_column_scan(&self) -> bool {
        true
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        Self::is_supported_gt_zero_filter(expr).is_some()
    }

    fn plan_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let batch = self.build_native_batch(&req)?;
        Ok((
            vec![IoMorsel::Custom(Arc::new(MockNativeMorsel { batch }))],
            ScanPlanStats::default(),
        ))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        _batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        match morsel {
            IoMorsel::Custom(c) => {
                let m = c
                    .as_any()
                    .downcast_ref::<MockNativeMorsel>()
                    .expect("MockNativeMorsel");
                Ok(vec![m.batch.clone()])
            }
            _ => exn::bail!(IoError::internal("unexpected morsel kind")),
        }
    }
}

fn make_hits_batch() -> (Arc<Schema>, RowVector) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("UserID", DataType::Int64, false),
        Field::new("URL", DataType::Utf8, true),
        Field::new("SearchPhrase", DataType::Utf8, true),
        Field::new("Referer", DataType::Utf8, true),
        Field::new("Payload", DataType::Binary, true),
        Field::new("DictTag", DataType::Utf8, true),
    ]));

    let user_ids = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]),
        nulls: None,
    });
    let urls = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("https://example.com".to_owned()),
            ScalarValue::Utf8(String::new()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("你好世界".to_owned()),
            ScalarValue::Utf8("café".to_owned()),
            ScalarValue::Utf8("🦆🚀".to_owned()),
            ScalarValue::Utf8(String::new()),
            ScalarValue::Utf8("a".to_owned()),
        ],
    )
    .unwrap();
    let phrases = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("goosedb".to_owned()),
            ScalarValue::Utf8("rust".to_owned()),
            ScalarValue::Utf8(String::new()),
            ScalarValue::Utf8("数据库".to_owned()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8(String::new()),
            ScalarValue::Utf8("vector".to_owned()),
            ScalarValue::Utf8("hi".to_owned()),
        ],
    )
    .unwrap();
    let referrers = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("Alpha".to_owned()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("alpha".to_owned()),
            ScalarValue::Utf8("BETA".to_owned()),
            ScalarValue::Utf8(String::new()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("Beta".to_owned()),
            ScalarValue::Utf8("你好".to_owned()),
        ],
    )
    .unwrap();
    let payloads = Vector::from_scalars(
        &DataType::Binary,
        &[
            ScalarValue::Binary(vec![1, 2, 3, 4]),
            ScalarValue::Binary(Vec::new()),
            ScalarValue::Null(DataType::Binary),
            ScalarValue::Binary(vec![0xff, 0x00, 0xfe]),
            ScalarValue::Binary(vec![42]),
            ScalarValue::Binary(Vec::new()),
            ScalarValue::Binary(vec![1, 2]),
            ScalarValue::Null(DataType::Binary),
        ],
    )
    .unwrap();

    // Dictionary-encoded UTF-8 column exercising O(|D|) dictionary length evaluation with nulls
    // and multi-byte UTF-8.
    let dict_vals = match Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8(String::new()),
            ScalarValue::Utf8("αβγ".to_owned()),
            ScalarValue::Utf8("hello".to_owned()),
        ],
    )
    .unwrap()
    {
        Vector::Flat(f) => Arc::new(f),
        _ => unreachable!(),
    };
    let dict_tag = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32, 1, 2, 0, 1, 2, 1, 0]),
        values: dict_vals,
        nulls: Some(Bitmap::from_bools(&[
            true, true, false, true, true, true, false, true,
        ])),
    });

    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![user_ids, urls, phrases, referrers, payloads, dict_tag],
        8,
    )
    .unwrap();
    (schema, batch)
}

fn eval_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let batches = match ctx.execute_etl_sql(sql).expect("query execution") {
        SqlOutput::Rows { batches, .. } => batches,
        SqlOutput::Explain(text) => panic!("unexpected EXPLAIN output for `{sql}`:\n{text}"),
    };
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows {
            if batch.selection.as_ref().is_some_and(|s| !s.is_selected(r)) {
                continue;
            }
            let mut row = Vec::with_capacity(batch.columns.len());
            for c in &batch.columns {
                row.push(c.get_scalar(r));
            }
            rows.push(row);
        }
    }
    rows
}

fn explain_text(ctx: &mut SessionContext, sql: &str) -> String {
    match ctx
        .execute_etl_sql(&format!("EXPLAIN {sql}"))
        .expect("explain execution")
    {
        SqlOutput::Explain(text) => text,
        SqlOutput::Rows { .. } => panic!("expected EXPLAIN output for `{sql}`"),
    }
}

#[test]
fn fallback_sub_column_sql_parity_and_explain_matrix() {
    let (schema, batch) = make_hits_batch();
    let baseline_mem = Arc::new(MemoryTableSource::new(
        "hits_base",
        (*schema).clone(),
        vec![batch.clone()],
    ));
    let enabled_mem = Arc::new(MemoryTableSource::new(
        "hits_sub",
        (*schema).clone(),
        vec![batch],
    ));

    let mut ctx = SessionContext::new();
    ctx.register_table("hits_base", baseline_mem);
    ctx.register_table(
        "hits_sub",
        Arc::new(FallbackSubColumnSource { inner: enabled_mem }),
    );

    // (SQL template with {t}, expected substring in EXPLAIN on hits_sub, forbidden substring)
    let queries: &[(&str, Option<&str>, Option<&str>)] = &[
        // Q27-style: single URL:CharLen shared by AVG(LENGTH(URL)) and WHERE URL <> ''
        (
            "SELECT AVG(LENGTH(URL)), COUNT(*) FROM {t} WHERE URL <> ''",
            Some("URL:CharLen"),
            Some("URL:ByteLen"),
        ),
        // Q30-style: pure empty test lowers to ByteLen
        (
            "SELECT UserID, COUNT(*) FROM {t} WHERE SearchPhrase <> '' GROUP BY UserID ORDER BY UserID",
            Some("SearchPhrase:ByteLen"),
            Some("SearchPhrase:CharLen"),
        ),
        // Q28-style negative: Full join CharLen must stay Full
        (
            "SELECT LOWER(Referer), AVG(LENGTH(Referer)) FROM {t} GROUP BY 1 ORDER BY 1",
            None,
            Some("Referer:CharLen"),
        ),
        // Composite expression fusion above derived Int32 slots
        (
            "SELECT UserID, LENGTH(URL) + LENGTH(SearchPhrase) AS total \
             FROM {t} \
             WHERE LENGTH(URL) + LENGTH(SearchPhrase) > 5 \
             ORDER BY UserID",
            Some("URL:CharLen"),
            None,
        ),
        // CASE + dual CharLen & ByteLen (OCTET_LENGTH)
        (
            "SELECT UserID, \
                    CASE WHEN URL <> '' THEN LENGTH(URL) ELSE -1 END AS c, \
                    OCTET_LENGTH(URL) AS b \
             FROM {t} ORDER BY UserID",
            Some("URL:ByteLen"),
            None,
        ),
        // FILTER aggregates + IsValid
        (
            "SELECT COUNT(*) FILTER (WHERE URL <> ''), \
                    COUNT(*) FILTER (WHERE URL = ''), \
                    COUNT(*) FILTER (WHERE Referer IS NULL), \
                    COUNT(*) FILTER (WHERE Referer IS NOT NULL) \
             FROM {t}",
            Some("Referer:IsValid"),
            None,
        ),
        // Transparent Limit + Sort above TableScan
        (
            "SELECT UserID FROM {t} ORDER BY LENGTH(URL) DESC NULLS LAST, UserID ASC LIMIT 4",
            Some("URL:CharLen"),
            None,
        ),
        // Binary LENGTH + OCTET_LENGTH + empty binary comparison -> single Payload:ByteLen
        (
            "SELECT UserID, LENGTH(Payload), OCTET_LENGTH(Payload) \
             FROM {t} WHERE Payload <> X'' ORDER BY UserID",
            Some("Payload:ByteLen"),
            Some("Payload:CharLen"),
        ),
        // Dictionary-encoded UTF-8 column with multi-byte chars, empty strings, and NULLs
        (
            "SELECT UserID, LENGTH(DictTag), OCTET_LENGTH(DictTag) \
             FROM {t} WHERE DictTag <> '' ORDER BY UserID",
            Some("DictTag:CharLen"),
            None,
        ),
    ];

    for (template, expected_explain, forbidden_explain) in queries {
        let base_sql = template.replace("{t}", "hits_base");
        let sub_sql = template.replace("{t}", "hits_sub");

        let plan = explain_text(&mut ctx, &sub_sql);
        if let Some(needle) = expected_explain {
            assert!(
                plan.contains(needle),
                "expected `{needle}` in EXPLAIN for `{sub_sql}`:\n{plan}"
            );
        }
        if let Some(forbidden) = forbidden_explain {
            assert!(
                !plan.contains(forbidden),
                "did not expect `{forbidden}` in EXPLAIN for `{sub_sql}`:\n{plan}"
            );
        }

        let base_rows = eval_rows(&mut ctx, &base_sql);
        let sub_rows = eval_rows(&mut ctx, &sub_sql);
        assert_eq!(
            sub_rows, base_rows,
            "result mismatch between baseline and sub-column execution for `{sub_sql}`"
        );
    }
}

#[test]
fn native_sub_column_source_skips_full_payload_and_elides_exact_filter() {
    let (schema, batch) = make_hits_batch();
    let baseline_mem = Arc::new(MemoryTableSource::new(
        "hits_base",
        (*schema).clone(),
        vec![batch.clone()],
    ));
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let native = Arc::new(MockNativeSubColumnSource {
        name: "hits_native".to_owned(),
        schema: Arc::clone(&schema),
        batch,
        // Col 1 = URL, Col 2 = SearchPhrase: panic if Full payload is ever requested!
        forbid_full_cols: vec![1, 2],
        recorded_plans: Arc::clone(&recorded),
    });

    let mut ctx = SessionContext::new();
    ctx.register_table("hits_base", baseline_mem);
    ctx.register_table("hits_native", native);

    // 1. Q27-style: single URL:CharLen + FilterExec elided by native exact scan filter.
    let q27_base = "SELECT AVG(LENGTH(URL)), COUNT(*) FROM hits_base WHERE URL <> ''";
    let q27_native = "SELECT AVG(LENGTH(URL)), COUNT(*) FROM hits_native WHERE URL <> ''";
    let q27_explain = explain_text(&mut ctx, q27_native);
    assert!(q27_explain.contains("URL:CharLen"), "{q27_explain}");
    assert!(
        !q27_explain.contains("FilterExec"),
        "expected FilterExec elided for exact native URL:CharLen > 0:\n{q27_explain}"
    );
    assert_eq!(
        eval_rows(&mut ctx, q27_native),
        eval_rows(&mut ctx, q27_base)
    );

    // 2. Q30-style: SearchPhrase:ByteLen + UserID:Full, FilterExec elided.
    let q30_base = "SELECT UserID, COUNT(*) FROM hits_base WHERE SearchPhrase <> '' GROUP BY UserID ORDER BY UserID";
    let q30_native = "SELECT UserID, COUNT(*) FROM hits_native WHERE SearchPhrase <> '' GROUP BY UserID ORDER BY UserID";
    let q30_explain = explain_text(&mut ctx, q30_native);
    assert!(
        q30_explain.contains("SearchPhrase:ByteLen"),
        "{q30_explain}"
    );
    assert!(
        !q30_explain.contains("FilterExec"),
        "expected FilterExec elided for exact native SearchPhrase:ByteLen > 0:\n{q30_explain}"
    );
    assert_eq!(
        eval_rows(&mut ctx, q30_native),
        eval_rows(&mut ctx, q30_base)
    );

    // Verify native source recorded strictly sub-column requests for URL (col 1) and SearchPhrase
    // (col 2).
    let plans = recorded.lock().unwrap();
    assert!(plans.len() >= 2, "expected recorded native scan plans");
    assert!(
        plans
            .iter()
            .any(|p| p.contains(&(1, ColumnProjection::CharLen))),
        "expected URL:CharLen native scan plan: {plans:?}"
    );
    assert!(
        plans
            .iter()
            .any(|p| p.contains(&(2, ColumnProjection::ByteLen))),
        "expected SearchPhrase:ByteLen native scan plan: {plans:?}"
    );
    for plan in plans.iter() {
        assert!(!plan.contains(&(1, ColumnProjection::Full)));
        assert!(!plan.contains(&(2, ColumnProjection::Full)));
    }
}

#[test]
fn goose_native_varlen_offsets_dict_and_is_valid_zero_payload_io() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("CounterID", DataType::Int32, false),
        Field::new("URL", DataType::Utf8, true),
        Field::new("SearchPhrase", DataType::Utf8, true),
        Field::new("DictTag", DataType::Utf8, true),
        Field::new("Payload", DataType::Binary, true),
        Field::new("AllNonNull", DataType::Utf8, false),
        Field::new("AllNull", DataType::Utf8, true),
    ]));

    let num_rows = 12_000usize;
    let mut counter_ids = Vec::with_capacity(num_rows);
    let mut urls = Vec::with_capacity(num_rows);
    let mut phrases = Vec::with_capacity(num_rows);
    let mut dict_tags = Vec::with_capacity(num_rows);
    let mut payloads = Vec::with_capacity(num_rows);
    let mut all_non_null = Vec::with_capacity(num_rows);
    let mut all_null = Vec::with_capacity(num_rows);

    let pad = "segment_payload_0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    for i in 0..num_rows {
        counter_ids.push(ScalarValue::Int32((i % 7) as i32));
        // High-cardinality long UTF-8 URLs (ASCII + multi-byte UTF-8 + empty + NULL) so the
        // column writes `StreamKind::VarlenOffsets` with payload >> offsets.
        let url = match i % 11 {
            0 => ScalarValue::Utf8(String::new()),
            1 => ScalarValue::Null(DataType::Utf8),
            2 => ScalarValue::Utf8(format!("https://example.org/路径/{i:06}/🦆🚀/{pad}/{i}")),
            3 => ScalarValue::Utf8(format!("https://café.example/{i:06}/{pad}/{pad}")),
            _ => ScalarValue::Utf8(format!("https://example.com/item/{i:06}/{pad}/{pad}/{i}")),
        };
        urls.push(url);

        let phrase = match i % 9 {
            0..=4 => ScalarValue::Utf8(String::new()),
            5 => ScalarValue::Null(DataType::Utf8),
            6 => ScalarValue::Utf8(format!("数据库查询-{i:06}-{pad}")),
            _ => ScalarValue::Utf8(format!("search-term-{i:06}-{pad}")),
        };
        phrases.push(phrase);

        // Low-cardinality dictionary-encoded UTF-8 column (ASCII, multi-byte, empty, NULL)
        // exercising O(|D|) dictionary length evaluation and 64-row code filtering.
        let tag = match i % 6 {
            0 => ScalarValue::Utf8(String::new()),
            1 => ScalarValue::Utf8("αβγ".to_owned()),
            2 => ScalarValue::Utf8("hello".to_owned()),
            3 => ScalarValue::Utf8("🦆🚀".to_owned()),
            4 => ScalarValue::Null(DataType::Utf8),
            _ => ScalarValue::Utf8("goosedb-tag".to_owned()),
        };
        dict_tags.push(tag);

        let payload = match i % 8 {
            0 => ScalarValue::Binary(Vec::new()),
            1 => ScalarValue::Null(DataType::Binary),
            _ => {
                let mut bytes = format!("bin-{i:06}-{pad}").into_bytes();
                bytes.push((i & 0xff) as u8);
                ScalarValue::Binary(bytes)
            }
        };
        payloads.push(payload);

        all_non_null.push(ScalarValue::Utf8(format!("always-present-{i:06}-{pad}")));
        all_null.push(ScalarValue::Null(DataType::Utf8));
    }

    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int32, &counter_ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &urls).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &phrases).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &dict_tags).unwrap(),
            Vector::from_scalars(&DataType::Binary, &payloads).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &all_non_null).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &all_null).unwrap(),
        ],
        num_rows,
    )
    .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let goose_path = tmp.path().join("hits_subcol.goose");
    let opts = goose_lakehouse::GooseWriteOptions {
        page_rows: Some(2048),
        stripe_rows: Some(6000),
        ..Default::default()
    };
    goose_lakehouse::write_goose_file(
        &goose_path,
        &schema,
        std::slice::from_ref(&batch),
        opts,
        &[],
        goose_lakehouse::SinkWriteMode::Overwrite,
    )
    .unwrap();

    let open_goose = || {
        Arc::new(
            goose_lakehouse::GooseTableSource::open_location(
                "hits_goose",
                goose_path.to_str().unwrap(),
                goose_io::credentials::StorageCredentials::default(),
            )
            .unwrap(),
        )
    };

    let mem_src: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
        "hits_mem",
        (*schema).clone(),
        vec![batch],
    ));

    // Run across both 1-driver and 4-driver (sub-stripe page-range morsel split) configs.
    for drivers in [1usize, 4usize] {
        let config = goose_exec::ExecutionConfig {
            num_drivers: drivers,
            ..Default::default()
        };
        let mut ctx = SessionContext::with_config(config);
        ctx.register_table("hits_mem", Arc::clone(&mem_src));
        ctx.register_table("hits_goose", open_goose());

        // 1. ClickBench Q27: single URL:CharLen, FilterExec elided, exact parity.
        let q27_mem = "SELECT CounterID, AVG(LENGTH(URL)) AS l, COUNT(*) AS c \
                       FROM hits_mem WHERE URL <> '' GROUP BY CounterID ORDER BY CounterID";
        let q27_goose = "SELECT CounterID, AVG(LENGTH(URL)) AS l, COUNT(*) AS c \
                         FROM hits_goose WHERE URL <> '' GROUP BY CounterID ORDER BY CounterID";
        let q27_explain = explain_text(&mut ctx, q27_goose);
        assert!(q27_explain.contains("URL:CharLen"), "{q27_explain}");
        assert!(
            !q27_explain.contains("FilterExec"),
            "expected FilterExec elided for native .goose URL:CharLen > 0:\n{q27_explain}"
        );
        assert_eq!(eval_rows(&mut ctx, q27_goose), eval_rows(&mut ctx, q27_mem));

        // 2. ClickBench Q30-style: unprojected SearchPhrase <> '' -> SearchPhrase:ByteLen,
        //    FilterExec elided, filter-only sub-column pruned out of scan output projection, exact
        //    parity.
        let q30_mem = "SELECT CounterID, COUNT(*) AS c FROM hits_mem \
                       WHERE SearchPhrase <> '' GROUP BY CounterID ORDER BY CounterID";
        let q30_goose = "SELECT CounterID, COUNT(*) AS c FROM hits_goose \
                         WHERE SearchPhrase <> '' GROUP BY CounterID ORDER BY CounterID";
        let q30_explain = explain_text(&mut ctx, q30_goose);
        assert!(
            q30_explain.contains("SearchPhrase:ByteLen"),
            "{q30_explain}"
        );
        assert!(
            !q30_explain.contains("FilterExec"),
            "expected FilterExec elided for native .goose SearchPhrase:ByteLen > 0:\n{q30_explain}"
        );
        let q30_scan_line = q30_explain
            .lines()
            .find(|line| line.contains("MorselScanExec"))
            .unwrap_or("");
        assert!(
            q30_scan_line.contains("projection=[CounterID]")
                && q30_scan_line.contains("filters=[(SearchPhrase:ByteLen > 0)]"),
            "expected filter-only SearchPhrase:ByteLen pruned out of MorselScanExec projection:\n{q30_explain}"
        );
        assert_eq!(eval_rows(&mut ctx, q30_goose), eval_rows(&mut ctx, q30_mem));

        // 3. Multi-byte UTF-8 CharLen vs ByteLen + Binary + DictBitPack O(|D|) + IsValid + negative
        //    Q28 guard + mixed Full & CharLen on the same column + zero-output-column count
        //    filters.
        let parity_queries = [
            "SELECT COUNT(*) FROM {t} WHERE URL <> ''",
            "SELECT COUNT(*) FROM {t} WHERE LENGTH(URL) > 100",
            "SELECT SUM(LENGTH(URL)), SUM(OCTET_LENGTH(URL)), \
                    COUNT(*) FILTER (WHERE URL IS NULL), \
                    COUNT(*) FILTER (WHERE URL IS NOT NULL) \
             FROM {t}",
            "SELECT CounterID, SUM(LENGTH(DictTag)), SUM(OCTET_LENGTH(DictTag)), COUNT(*) \
             FROM {t} WHERE LENGTH(DictTag) > 2 GROUP BY CounterID ORDER BY CounterID",
            "SELECT SUM(LENGTH(DictTag)), SUM(OCTET_LENGTH(DictTag)), \
                    COUNT(*) FILTER (WHERE DictTag IS NULL) \
             FROM {t}",
            "SELECT SUM(LENGTH(Payload)), SUM(OCTET_LENGTH(Payload)), COUNT(*) \
             FROM {t} WHERE Payload <> X''",
            "SELECT COUNT(*) FILTER (WHERE AllNonNull IS NOT NULL), \
                    COUNT(*) FILTER (WHERE AllNonNull IS NULL), \
                    COUNT(*) FILTER (WHERE AllNull IS NULL), \
                    COUNT(*) FILTER (WHERE AllNull IS NOT NULL) \
             FROM {t}",
            "SELECT CounterID, AVG(LENGTH(URL)), MIN(URL), COUNT(*) \
             FROM {t} WHERE URL <> '' GROUP BY CounterID ORDER BY CounterID",
            "SELECT CounterID, COUNT(*) FROM {t} \
             WHERE LENGTH(URL) + LENGTH(SearchPhrase) > 120 \
             GROUP BY CounterID ORDER BY CounterID",
            "SELECT CounterID, LENGTH(URL) AS c FROM {t} \
             WHERE CounterID = 2 AND LENGTH(URL) > 180 \
             ORDER BY c DESC LIMIT 10",
        ];
        for template in parity_queries {
            let mem_sql = template.replace("{t}", "hits_mem");
            let goose_sql = template.replace("{t}", "hits_goose");
            assert_eq!(
                eval_rows(&mut ctx, &goose_sql),
                eval_rows(&mut ctx, &mem_sql),
                "parity mismatch (drivers={drivers}) for `{goose_sql}`"
            );
        }
    }

    // 4. Hard quantitative I/O proof: URL sub-column scan reads strictly VarlenOffsets only (zero
    //    URL payload bytes) and PageIndex-only IsValid reads zero payload/offsets bytes.
    let sub_source = open_goose();
    let full_source = open_goose();
    let is_valid_source = open_goose();
    let mut ctx = SessionContext::new();
    ctx.register_table("hits_sub", Arc::clone(&sub_source) as Arc<dyn TableSource>);
    ctx.register_table(
        "hits_full",
        Arc::clone(&full_source) as Arc<dyn TableSource>,
    );
    ctx.register_table(
        "hits_valid",
        Arc::clone(&is_valid_source) as Arc<dyn TableSource>,
    );

    let _ = eval_rows(
        &mut ctx,
        "SELECT AVG(LENGTH(URL)), COUNT(*) FROM hits_sub WHERE URL <> ''",
    );
    let sub_bytes = sub_source.scan_metrics().bytes_read;

    let _ = eval_rows(
        &mut ctx,
        "SELECT AVG(LENGTH(URL)), MIN(URL), COUNT(*) FROM hits_full WHERE URL <> ''",
    );
    let full_bytes = full_source.scan_metrics().bytes_read;

    let valid_sql = "SELECT COUNT(*) FILTER (WHERE AllNonNull IS NOT NULL), \
                     COUNT(*) FILTER (WHERE AllNull IS NULL) \
                     FROM hits_valid";
    let valid_explain = explain_text(&mut ctx, valid_sql);
    assert!(
        valid_explain.contains("AllNonNull:IsValid"),
        "{valid_explain}"
    );
    assert!(valid_explain.contains("AllNull:IsValid"), "{valid_explain}");
    let _ = eval_rows(&mut ctx, valid_sql);
    let valid_bytes = is_valid_source.scan_metrics().bytes_read;

    assert!(
        sub_bytes > 0 && full_bytes > sub_bytes * 10,
        "expected VarlenOffsets sub-column scan ({sub_bytes} B) to skip URL payload ({full_bytes} B)"
    );
    assert_eq!(
        valid_bytes, 0,
        "expected PageIndex-only IsValid over AllNonNull/AllNull to read 0 payload/offsets bytes, got {valid_bytes}"
    );
}

#[test]
fn goose_multithreaded_length_pruned_pages_preserve_sidecars_for_sibling_morsels() {
    use goose_exec::ExecutionConfig;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();

    // 1. High-cardinality pseudo-random strings across 5 length blocks (FSST / Zstd-dict / Plain).
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("d", DataType::Utf8, false),
    ]));
    let alphabet = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut state = 0x5EED_CAFE_1234_5678u64;
    let mut next_u64 = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        state
    };
    let lengths = [16usize, 106, 506, 1006, 5006];
    let tags = ["alpha", "beta", "gamma"];
    let total_rows = lengths.len() * 2_000;
    let mut ids = Vec::with_capacity(total_rows);
    let mut s_builder = StringViewBuilder::with_capacity(total_rows);
    let mut d_builder = StringViewBuilder::with_capacity(total_rows);
    let mut scratch = String::with_capacity(5006);
    for (block, &len) in lengths.iter().enumerate() {
        for r in 0..2_000 {
            ids.push((block * 2_000 + r) as i64);
            scratch.clear();
            for _ in 0..len {
                let idx = (next_u64() >> 32) as usize % alphabet.len();
                scratch.push(alphabet[idx] as char);
            }
            s_builder.try_append_str(&scratch).unwrap();
            d_builder.try_append_str(tags[block % tags.len()]).unwrap();
        }
    }
    let rand_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from(ids),
                nulls: None,
            }),
            Vector::Flat(s_builder.finish()),
            Vector::Flat(d_builder.finish()),
        ],
    )
    .unwrap();
    let rand_path = dir.path().join("synth_random.goose");
    goose_lakehouse::write_goose_file(
        &rand_path,
        &schema,
        std::slice::from_ref(&rand_batch),
        goose_lakehouse::GooseWriteOptions::default(),
        &[],
        goose_lakehouse::SinkWriteMode::Overwrite,
    )
    .unwrap();

    // 2. Low-cardinality repeated strings across the same 5 length blocks (DictBitPack).
    let dict_path = dir.path().join("synth_repeat.goose");
    let mut writer_ctx = SessionContext::new();
    let copy_sql = format!(
        "COPY (
            SELECT i AS id,
                   CASE WHEN i < 2000 THEN repeat('a', 16)
                        WHEN i < 4000 THEN repeat('b', 106)
                        WHEN i < 6000 THEN repeat('c', 506)
                        WHEN i < 8000 THEN repeat('d', 1006)
                        ELSE repeat('e', 5006)
                   END AS s
            FROM range(10000) t(i)
        ) TO '{}' WITH (FORMAT GOOSE, OVERWRITE TRUE)",
        dict_path.display()
    );
    writer_ctx.execute_etl_sql(&copy_sql).unwrap();

    // Verify deterministic sequential execution of pruned page-range morsels before unpruned
    // sibling morsels sharing the same `SharedStripeMeta` on both files.
    for path in [&rand_path, &dict_path] {
        let src = goose_lakehouse::GooseTableSource::open_location(
            "t",
            path.to_str().unwrap(),
            goose_io::credentials::StorageCredentials::default(),
        )
        .unwrap();
        let sub_id = goose_ir::next_column_id();
        let scan_fields = [ScanField {
            col: 1,
            projection: ColumnProjection::CharLen,
            id: sub_id,
        }];
        let len_pred = Expr::BinaryExpr {
            left: Box::new(Expr::Column {
                id: sub_id,
                qualifier: None,
                name: "s".into(),
                data_type: DataType::Int32,
            }),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int32(4000))),
            data_type: DataType::Boolean,
        };
        let (morsels, _) = src
            .plan_morsels(
                ScanPlanRequest::new(None, std::slice::from_ref(&len_pred), 2048)
                    .with_scan_fields(Some(&scan_fields))
                    .with_drivers(4),
            )
            .unwrap();
        assert!(
            morsels.len() > 1,
            "expected multi-driver scan of {} to split stripe into multiple page-range morsels",
            path.display()
        );
        let mut matched = 0usize;
        for morsel in &morsels {
            for batch in src.read_morsel(morsel, 2048).unwrap() {
                matched += batch.active_rows();
            }
        }
        assert_eq!(
            matched,
            2_000,
            "sequential morsel order for {}",
            path.display()
        );
    }

    // Verify end-to-end SQL across single and multi-driver counts (1, 2, 4, 8) for both
    // `LENGTH` (`CharLen`) and `OCTET_LENGTH` (`ByteLen`).
    for drivers in [1usize, 2, 4, 8] {
        let mut ctx =
            SessionContext::with_config(ExecutionConfig::default().with_num_drivers(drivers));
        for (label, path) in [("random", &rand_path), ("repeat", &dict_path)] {
            for pred in ["LENGTH(s) > 4000", "OCTET_LENGTH(s) > 4000"] {
                let sql = format!("SELECT COUNT(*) FROM '{}' WHERE {pred}", path.display());
                for run in 0..3 {
                    let rows = eval_rows(&mut ctx, &sql);
                    assert_eq!(
                        rows,
                        vec![vec![ScalarValue::Int64(2_000)]],
                        "label={label} drivers={drivers} pred={pred} run={run}"
                    );
                }
            }
            let all_sql = format!("SELECT COUNT(*) FROM '{}'", path.display());
            assert_eq!(
                eval_rows(&mut ctx, &all_sql),
                vec![vec![ScalarValue::Int64(10_000)]],
                "unfiltered label={label} drivers={drivers}"
            );
        }
    }
}
