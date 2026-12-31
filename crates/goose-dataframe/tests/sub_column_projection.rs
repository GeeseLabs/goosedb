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
