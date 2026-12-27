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

use std::any::Any;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_dataframe::internal::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_io::MemoryTableSource;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;

fn collect_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    match ctx.execute_etl_sql(sql).unwrap() {
        SqlOutput::Rows { batches, .. } => {
            let mut out = Vec::new();
            for b in batches {
                let dense = b.compact();
                for r in 0..dense.num_rows {
                    out.push(dense.columns.iter().map(|c| c.get_scalar(r)).collect());
                }
            }
            out
        }
        other => panic!("expected Rows for `{sql}`, got {other:?}"),
    }
}

/// Test-only `TableSource` that runs an intervening SQL statement on the first scan attempt,
/// deterministically exercising mid-DML `OPTIMIZE` (pure `replace`) vs real data mutations.
struct MidScanTriggerSource {
    inner: MemoryTableSource,
    table_loc: String,
    intervening_sql: String,
    calls: Arc<AtomicUsize>,
}

impl MidScanTriggerSource {
    fn new(
        schema: Arc<Schema>,
        ids: &[i64],
        table_loc: String,
        intervening_sql: String,
        calls: Arc<AtomicUsize>,
    ) -> Self {
        let scalars: Vec<ScalarValue> = ids.iter().map(|&id| ScalarValue::Int64(id)).collect();
        let col = Vector::from_scalars(&DataType::Int64, &scalars).unwrap();
        let batch = RowVector::new(Arc::clone(&schema), vec![col]).unwrap();
        let inner = MemoryTableSource::new("trigger", (*schema).clone(), vec![batch]);
        Self {
            inner,
            table_loc,
            intervening_sql,
            calls,
        }
    }
}

impl TableSource for MidScanTriggerSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn plan_morsels(
        &self,
        request: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.inner.plan_morsels(request)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        if self.calls.fetch_add(1, Ordering::AcqRel) == 0 {
            let mut other = SessionContext::new();
            other
                .execute_etl_sql(&format!(
                    "CREATE TABLE IF NOT EXISTS items (id BIGINT NOT NULL, val BIGINT NOT NULL) \
                     USING ICEBERG LOCATION '{}'",
                    self.table_loc
                ))
                .expect("register table for intervening op");
            other
                .execute_etl_sql(&self.intervening_sql)
                .expect("intervening SQL must succeed");
        }
        self.inner.read_morsel(morsel, batch_size)
    }
}

#[test]
fn sql_dml_transparently_retries_pure_optimize_replace_but_rejects_data_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let tbl_loc = dir.path().join("det_retry");
    let loc_str = tbl_loc.display().to_string();

    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE items (id BIGINT NOT NULL, val BIGINT NOT NULL) \
         USING ICEBERG LOCATION '{loc_str}'"
    ))
    .unwrap();
    for i in 1..=6i64 {
        ctx.execute_etl_sql(&format!("INSERT INTO items VALUES ({i}, {})", i * 10))
            .unwrap();
    }

    // 1. Intervening OPTIMIZE WITH (pure physical `replace`) compacts all 6 files mid-UPDATE while
    //    referencing a table function (`range(1, 2)`) stored in `adhoc_sources` (verifying retries
    //    preserve ad-hoc sources instead of failing with TableNotFound).
    let opt_calls = Arc::new(AtomicUsize::new(0));
    let trigger_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    ctx.register_table(
        "trigger",
        Arc::new(MidScanTriggerSource::new(
            Arc::clone(&trigger_schema),
            &[1, 2],
            loc_str.clone(),
            "OPTIMIZE items".to_owned(),
            Arc::clone(&opt_calls),
        )),
    );
    ctx.execute_etl_sql(
        "UPDATE items SET val = val + 5 \
         FROM trigger, range(1, 2) AS r(k) \
         WHERE items.id = trigger.id AND r.k = 1",
    )
    .unwrap();
    assert_eq!(
        opt_calls.load(Ordering::Acquire),
        2,
        "UPDATE must transparently retry once after intervening pure-replace OPTIMIZE"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM items ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(15)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(25)],
            vec![ScalarValue::Int64(3), ScalarValue::Int64(30)],
            vec![ScalarValue::Int64(4), ScalarValue::Int64(40)],
            vec![ScalarValue::Int64(5), ScalarValue::Int64(50)],
            vec![ScalarValue::Int64(6), ScalarValue::Int64(60)],
        ]
    );

    // 1b. Append extra small files and verify MERGE INTO also transparently retries across
    //     intervening pure-replace OPTIMIZE while preserving ad-hoc table functions.
    ctx.execute_etl_sql("INSERT INTO items VALUES (7, 70)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO items VALUES (8, 80)")
        .unwrap();
    let merge_calls = Arc::new(AtomicUsize::new(0));
    ctx.register_table(
        "trigger",
        Arc::new(MidScanTriggerSource::new(
            Arc::clone(&trigger_schema),
            &[7, 9],
            loc_str.clone(),
            "OPTIMIZE items".to_owned(),
            Arc::clone(&merge_calls),
        )),
    );
    ctx.execute_etl_sql(
        "MERGE INTO items AS t \
         USING (SELECT trigger.id FROM trigger, range(1, 2) AS r(k) WHERE r.k = 1) AS s \
         ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET val = t.val + 7 \
         WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, 90)",
    )
    .unwrap();
    assert_eq!(
        merge_calls.load(Ordering::Acquire),
        2,
        "MERGE INTO must transparently retry once after intervening pure-replace OPTIMIZE"
    );
    assert_eq!(
        collect_rows(
            &mut ctx,
            "SELECT id, val FROM items WHERE id IN (7, 8, 9) ORDER BY id"
        ),
        vec![
            vec![ScalarValue::Int64(7), ScalarValue::Int64(77)],
            vec![ScalarValue::Int64(8), ScalarValue::Int64(80)],
            vec![ScalarValue::Int64(9), ScalarValue::Int64(90)],
        ]
    );

    let delete_calls = Arc::new(AtomicUsize::new(0));
    ctx.register_table(
        "trigger",
        Arc::new(MidScanTriggerSource::new(
            Arc::clone(&trigger_schema),
            &[8],
            loc_str.clone(),
            "OPTIMIZE items WITH (DATA, FORCE)".to_owned(),
            Arc::clone(&delete_calls),
        )),
    );
    ctx.execute_etl_sql("DELETE FROM items WHERE id IN (SELECT id FROM trigger)")
        .unwrap();
    assert_eq!(delete_calls.load(Ordering::Acquire), 2);
    assert!(collect_rows(&mut ctx, "SELECT id FROM items WHERE id = 8").is_empty());

    // 2. Intervening real data mutation (`DELETE`) mid-UPDATE MUST NOT blindly retry; fails with
    //    `CasConflict` on attempt 1.
    let del_calls = Arc::new(AtomicUsize::new(0));
    ctx.register_table(
        "trigger",
        Arc::new(MidScanTriggerSource::new(
            trigger_schema,
            &[3],
            loc_str,
            "DELETE FROM items WHERE id = 6".to_owned(),
            Arc::clone(&del_calls),
        )),
    );
    let err = ctx
        .execute_etl_sql("UPDATE items SET val = val + 1 FROM trigger WHERE items.id = trigger.id")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");
    assert_eq!(
        del_calls.load(Ordering::Acquire),
        1,
        "intervening non-replace data mutation must NOT trigger blind retry"
    );
}

#[test]
fn concurrent_background_optimize_and_sql_dml_succeed_without_dml_409() {
    let dir = tempfile::tempdir().unwrap();
    let tbl_loc = dir.path().join("concurrent_opt");
    let loc_str = tbl_loc.display().to_string();

    let mut setup = SessionContext::new();
    setup
        .execute_etl_sql(&format!(
            "CREATE TABLE items (id BIGINT NOT NULL, val BIGINT NOT NULL) \
             USING ICEBERG LOCATION '{loc_str}'"
        ))
        .unwrap();
    for i in 1..=12i64 {
        setup
            .execute_etl_sql(&format!("INSERT INTO items VALUES ({i}, {})", i * 10))
            .unwrap();
    }

    let barrier = Arc::new(Barrier::new(2));
    let b_opt = Arc::clone(&barrier);
    let loc_opt = loc_str.clone();
    let opt_thread = std::thread::spawn(move || {
        let mut ctx = SessionContext::new();
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS items (id BIGINT NOT NULL, val BIGINT NOT NULL) \
             USING ICEBERG LOCATION '{loc_opt}'"
        ))
        .unwrap();
        b_opt.wait();
        // Background OPTIMIZE either commits or cleanly aborts on CasConflict if DML won first.
        if let Err(err) = ctx.execute_etl_sql("OPTIMIZE items") {
            assert_eq!(err.code, ErrorCode::CasConflict, "{err}");
        }
    });

    let mut dml_ctx = SessionContext::new();
    dml_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS items (id BIGINT NOT NULL, val BIGINT NOT NULL) \
             USING ICEBERG LOCATION '{loc_str}'"
        ))
        .unwrap();
    barrier.wait();

    // User-facing SQL DELETE and UPDATE must NEVER fail with 409 CasConflict during OPTIMIZE.
    dml_ctx
        .execute_etl_sql("DELETE FROM items WHERE id IN (1, 2)")
        .unwrap();
    dml_ctx
        .execute_etl_sql("UPDATE items SET val = val + 1 WHERE id IN (3, 4)")
        .unwrap();

    opt_thread.join().unwrap();

    let mut verify = SessionContext::new();
    verify
        .execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS items (id BIGINT NOT NULL, val BIGINT NOT NULL) \
             USING ICEBERG LOCATION '{loc_str}'"
        ))
        .unwrap();
    assert_eq!(
        collect_rows(&mut verify, "SELECT id, val FROM items ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(3), ScalarValue::Int64(31)],
            vec![ScalarValue::Int64(4), ScalarValue::Int64(41)],
            vec![ScalarValue::Int64(5), ScalarValue::Int64(50)],
            vec![ScalarValue::Int64(6), ScalarValue::Int64(60)],
            vec![ScalarValue::Int64(7), ScalarValue::Int64(70)],
            vec![ScalarValue::Int64(8), ScalarValue::Int64(80)],
            vec![ScalarValue::Int64(9), ScalarValue::Int64(90)],
            vec![ScalarValue::Int64(10), ScalarValue::Int64(100)],
            vec![ScalarValue::Int64(11), ScalarValue::Int64(110)],
            vec![ScalarValue::Int64(12), ScalarValue::Int64(120)],
        ]
    );
}

#[test]
fn cancelled_optimize_preserves_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("items");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE items (id BIGINT) USING ICEBERG LOCATION '{}'",
        root.display()
    ))
    .unwrap();
    for id in 1..=3 {
        ctx.execute_etl_sql(&format!("INSERT INTO items VALUES ({id})"))
            .unwrap();
    }
    let snapshot = || {
        goose_io::IcebergTableSource::open("items", &root, None)
            .unwrap()
            .current_snapshot_id()
            .unwrap()
    };
    let before = snapshot();
    for threads in [1, 4] {
        let mut sized = SessionContext::with_config(
            goose_exec::ExecutionConfig::default().with_num_drivers(threads),
        );
        sized.register_iceberg("items", &root, None).unwrap();
        let mut cancelled = sized.fork_for_direct_execution(Some(Arc::new(AtomicBool::new(true))));
        let err = cancelled
            .execute_etl_sql("OPTIMIZE TABLE items WITH (DATA, FORCE)")
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Cancelled, "{err}");
        assert_eq!(snapshot(), before);
    }
    ctx.execute_etl_sql("OPTIMIZE TABLE items WITH (DATA, FORCE)")
        .unwrap();
    assert_ne!(snapshot(), before);
}
