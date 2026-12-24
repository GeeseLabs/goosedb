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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_io::IoError;
use goose_io::TableSource;
use goose_io::iceberg::rest_client::TableIdentifier;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::WorkspaceTestExt;
use crate::prelude::*;
use crate::sql_fixture::SqlFixture;

fn scalar(output: SqlOutput) -> ScalarValue {
    let SqlOutput::Rows { batches, .. } = output else {
        panic!("expected rows");
    };
    batches[0].column(0).get_scalar(0)
}

#[test]
fn stage_execution_mode_inherits_and_resets_at_workspace_boundaries() {
    use goose_ir::StageExecutionMode::Auto;
    use goose_ir::StageExecutionMode::Batch;
    use goose_ir::StageExecutionMode::Interactive;

    let mut session = SessionContext::new();
    assert_eq!(session.config().stage_execution_mode, Auto);
    session
        .edit_workspace(
            r#"[defaults]
stage_execution_mode = "batch""#,
        )
        .unwrap();
    let mut child = session.fork().with_restricted_runtime(true);
    child
        .edit_restricted_workspace(
            r#"[defaults]
stage_execution_mode = "interactive""#,
        )
        .unwrap();
    assert_eq!(child.config().stage_execution_mode, Interactive);
    assert!(
        child
            .edit_restricted_workspace(
                r#"[defaults]
stage_execution_mode = "stream""#
            )
            .is_err()
    );
    assert_eq!(child.config().stage_execution_mode, Interactive);
    child
        .apply_workspace(&WorkspaceSpec::default(), TrustPosture::RemoteUntrusted)
        .unwrap();
    assert_eq!(child.config().stage_execution_mode, Batch);
    session
        .apply_workspace(&WorkspaceSpec::default(), TrustPosture::TrustedHost)
        .unwrap();
    assert_eq!(session.config().stage_execution_mode, Auto);
    assert_eq!(child.config().stage_execution_mode, Batch);
}

#[test]
fn directory_catalog_scans_the_registered_iceberg_revision() {
    use goose_io::iceberg::metadata::find_latest_metadata_file_with_version;
    use goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter;

    let root = std::env::temp_dir().join(format!("goose-directory-{}", goose_io::new_run_id()));
    let table_dir = root.join("physical-table");
    let mut writer = SessionContext::new();
    writer
        .execute_etl_sql(&format!(
            "CREATE TABLE staging(id BIGINT) LOCATION '{}'; INSERT INTO staging VALUES (2), (3)",
            table_dir.display()
        ))
        .unwrap();
    let meta_dir = table_dir.join("metadata");
    let (_, first) = find_latest_metadata_file_with_version(&meta_dir).unwrap();
    let catalog = S3CasCatalogAdapter::open(root.to_str().unwrap(), Default::default()).unwrap();
    let id = TableIdentifier {
        namespace: vec!["sales".into()],
        name: "events".into(),
    };
    let mut reader = SessionContext::new();
    reader
        .edit_workspace(&format!(
            r#"[defaults]
catalog="lake.sales"
[catalogs.lake]
type="iceberg"
uri="{}"
read_only=false"#,
            root.to_string_lossy().replace('\\', "\\\\")
        ))
        .unwrap();
    let register = |path: &std::path::Path| {
        format!(
            "REGISTER TABLE events USING ICEBERG LOCATION '{}'",
            path.display()
        )
    };
    assert!(
        reader
            .fork()
            .with_read_only(true)
            .execute_etl_sql(&register(&table_dir))
            .is_err()
    );
    assert!(
        catalog
            .load_table(&id.namespace, &id.name)
            .unwrap()
            .is_none()
    );
    let result = reader.execute_etl_sql(&register(&table_dir)).unwrap();
    let base = catalog
        .load_table(&id.namespace, &id.name)
        .unwrap()
        .unwrap();
    let SqlOutput::Rows { batches, .. } = result else {
        panic!("expected registration receipt")
    };
    assert_eq!(
        batches[0].column(0).get_scalar(0),
        ScalarValue::Utf8("events".into())
    );
    assert_eq!(
        batches[0].column(1).get_scalar(0),
        ScalarValue::Utf8(base.pointer.table_uuid.clone())
    );
    assert!(first.exists());
    assert!(root.join("_catalog/tables/sales/events.json").is_file());
    assert_eq!(
        catalog
            .load_table(&id.namespace, &id.name)
            .unwrap()
            .unwrap()
            .etag,
        base.etag
    );
    // An independent writer cannot advance the revision pinned by registration.
    writer
        .execute_etl_sql("INSERT INTO staging VALUES (7)")
        .unwrap();
    let (_, later) = find_latest_metadata_file_with_version(&meta_dir).unwrap();
    assert_ne!(first, later);
    assert_eq!(
        reader.list_mounted_tables("lake", Some("sales")).unwrap(),
        vec![("events".into(), "sales".into())]
    );
    assert_eq!(
        scalar(
            reader
                .fixture_output("SELECT SUM(id) FROM lake.sales.events")
                .unwrap()
        ),
        ScalarValue::Int64(5)
    );
    reader
        .execute_etl_sql("INSERT INTO events VALUES (9)")
        .unwrap();
    assert_eq!(
        scalar(reader.fixture_output("SELECT SUM(id) FROM events").unwrap()),
        ScalarValue::Int64(14)
    );
    reader
        .fixture_output("OPTIMIZE TABLE events (REMOVE_ORPHANS, DRY_RUN)")
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn mounted_directory_goose_names_and_writes_survive_use() {
    let dir = std::env::temp_dir().join(format!("goose-mount-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("report");
    std::fs::create_dir_all(&path).unwrap();
    let mut session = SessionContext::new();
    session
        .edit_workspace(&format!(
            r#"[defaults]
catalog="report"
[catalogs.report]
type="directory"
uri="{}"
read_only=false"#,
            path.to_string_lossy().replace('\\', "\\\\")
        ))
        .unwrap();
    session
        .execute_etl_sql(
            "CREATE TABLE events(id BIGINT) USING GOOSE; INSERT INTO events VALUES (4), (8)",
        )
        .unwrap();
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT SUM(report.events.id) FROM report.events")
                .unwrap()
        ),
        ScalarValue::Int64(12)
    );
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT events.* FROM report.events ORDER BY events.id LIMIT 1")
                .unwrap()
        ),
        ScalarValue::Int64(4)
    );
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT e.id FROM report.events AS e ORDER BY e.id LIMIT 1")
                .unwrap()
        ),
        ScalarValue::Int64(4)
    );
    assert!(
        session
            .fixture_output("SELECT another.events.id FROM report.events")
            .is_err()
    );
    assert!(
        session
            .fixture_output("SELECT unknown.e.id FROM report.events AS e")
            .is_err()
    );
    assert!(
        session
            .fixture_output("SELECT report.events.id FROM report.events AS e")
            .is_err()
    );
    session
        .execute_etl_sql("INSERT INTO report.events VALUES (16)")
        .unwrap();
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT SUM(events.id) FROM report.events")
                .unwrap()
        ),
        ScalarValue::Int64(28)
    );
    assert_eq!(
        scalar(session.fixture_output("SHOW TABLES").unwrap()),
        ScalarValue::Utf8("events".into())
    );
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT COUNT(*) FROM events")
                .unwrap()
        ),
        ScalarValue::Int64(3)
    );
    session
        .execute_etl_sql(
            "CREATE TABLE objects(payload VARIANT) USING GOOSE; INSERT INTO objects VALUES (parse_json('{\"key\":7}'))",
        )
        .unwrap();
    assert_eq!(
        scalar(
            session
                .fixture_output(
                    "SELECT CAST(report.objects.payload['key'] AS BIGINT) FROM report.objects"
                )
                .unwrap()
        ),
        ScalarValue::Int64(7),
    );
    session
        .execute_etl_sql("DROP TABLE report.events PURGE")
        .unwrap();
    session.edit_workspace("{}").unwrap();
    assert!(session.runtime_context().database().is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn context_snapshot_is_copy_on_write_and_secret_metadata_is_redacted() {
    let mut operator = SessionContext::new();
    operator
        .edit_workspace(
            r#"[auth.host]
type="s3"
access_key_id.literal="sample-id"
secret_access_key.literal="sample-value"
scope="s3://sample-bucket"
[catalogs.lake]
type="iceberg_rest"
uri="https://catalog.invalid/v1"
read_only=false"#,
        )
        .unwrap();
    let baseline = operator.runtime_context();
    let mut session = operator.fork().with_restricted_runtime(true);
    assert!(session.runtime_context().secrets().get("host").is_some());
    assert_eq!(
        scalar(session.fixture_output("SHOW CATALOGS").unwrap()),
        ScalarValue::Utf8("lake".into())
    );
    for invalid in [
        r#"[auth.bad]
type='aws_chain'"#,
        r#"[catalogs.other]
type='iceberg_rest'
uri='https://other.invalid'
auth='host'"#,
        r#"[auth.bad]
type='bearer'
token.file='/tmp/some-file'"#,
    ] {
        assert!(session.edit_restricted_workspace(invalid).is_err());
    }
    session
        .edit_restricted_workspace(
            r#"[auth.client]
type='bearer'
token.literal="sample-client-value"
[defaults]
catalog="lake.events""#,
        )
        .unwrap();
    assert!(baseline.secrets().get("host").is_some());
    assert!(baseline.secrets().get("client").is_none());
    assert!(baseline.database().is_none());
    assert_eq!(session.runtime_context().namespace(), Some("events"));
    assert_eq!(session.runtime_context().setting("timezone"), None);
    assert!(!format!("{:?}", session.runtime_context()).contains("sample-client-value"));
    let mut readonly = operator.fork().with_read_only(true);
    assert!(readonly.execute_etl_sql("SHOW CATALOGS").is_ok());
    assert!(readonly.execute_etl_sql("DROP SECRET host").is_err());
    assert!(readonly.execute_etl_sql("OPTIMIZE").is_err());
}

#[test]
fn optimizes_local_iceberg_data_from_sql() {
    let dir = std::env::temp_dir().join(format!("goose-optimize-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let table = dir.join("events");
    let mut session = SessionContext::new();
    session
        .execute_etl_sql(&format!(
            "CREATE TABLE events(id BIGINT) LOCATION '{}';
             INSERT INTO events VALUES (1), (2);
             INSERT INTO events VALUES (3)",
            table.display(),
        ))
        .unwrap();
    let dry = session
        .execute_etl_sql("OPTIMIZE TABLE events (DATA, FORCE, DRY_RUN)")
        .unwrap();
    let SqlOutput::Rows { batches, .. } = dry else {
        panic!("expected report");
    };
    assert_eq!(batches[0].column(2).get_scalar(0), ScalarValue::Int64(2));
    let done = session
        .execute_etl_sql("OPTIMIZE TABLE events (DATA, FORCE, SORT_BY (id))")
        .unwrap();
    let SqlOutput::Rows { batches, .. } = done else {
        panic!("expected report");
    };
    assert_eq!(batches[0].column(3).get_scalar(0), ScalarValue::Int64(1));
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT COUNT(*) FROM events")
                .unwrap()
        ),
        ScalarValue::Int64(3)
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[derive(Debug, Default)]
struct CountingDriver(AtomicUsize);
impl goose_io::FormatDriver for CountingDriver {
    fn name(&self) -> &str {
        "counting"
    }
    fn extensions(&self) -> &[&str] {
        &["counting"]
    }
    fn open_table(
        &self,
        ctx: &goose_io::FormatOpenContext<'_>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(goose_io::MemoryTableSource::new(
            ctx.name,
            Schema::new(vec![]),
            vec![],
        )))
    }
}

#[test]
fn remote_directory_reuses_the_qualified_source_only_within_one_lookup() {
    let mut session = SessionContext::new();
    let driver = Arc::new(CountingDriver::default());
    session.register_format_driver(driver.clone()).unwrap();
    session
        .edit_workspace(
            r#"[catalogs.archive]
type="directory"
uri="s3://example/root"
read_only=false"#,
        )
        .unwrap();
    for expected in 1..=2 {
        let table = session
            .inspect_mount_table(
                "archive",
                Some("ns"),
                "event.counting",
                "archive.ns.event.counting",
            )
            .unwrap()
            .unwrap();
        assert_eq!(driver.0.load(Ordering::Relaxed), expected);
        assert_eq!(table.location, "s3://example/root/ns/event.counting");
        assert_eq!(table.source.name(), "archive.ns.event.counting");
    }
}

#[test]
fn workspace_query_budgets_intersect_the_host_and_ambient_limits() {
    use goose_io::workspace::TrustPosture;
    use goose_io::workspace::WorkspaceFormat;
    use goose_io::workspace::parse_str;
    use goose_vector::ScanByteBudget;
    let mut ctx = SessionContext::new();
    let budget = ScanByteBudget::tracked(Some(100));
    budget
        .set_read_limits(goose_vector::ReadLimits {
            max_inflight: std::num::NonZeroU32::new(4),
            ..Default::default()
        })
        .unwrap();
    ctx.set_scan_byte_budget_for_test(budget);
    for (requested, expected) in [(200, 100), (50, 50)] {
        let spec = parse_str(
            &format!("version: 1\nlimits: {{max_scan: {requested}, max_inflight_reads: 8}}"),
            WorkspaceFormat::Yaml,
        )
        .unwrap();
        ctx.apply_workspace(&spec, TrustPosture::TrustedHost)
            .unwrap();
        let limits = ctx.runtime_context().workspace_limits();
        let budget = ctx.workspace_budget_for_test(&limits).unwrap();
        assert_eq!(budget.remaining(), Some(expected));
        assert_eq!(budget.read_limits().unwrap().max_inflight.unwrap().get(), 4);
        let _scope = ScanByteBudget::tracked(Some(10)).enter();
        assert_eq!(
            ctx.workspace_budget_for_test(&limits).unwrap().remaining(),
            Some(10)
        );
    }
}

#[test]
fn workspace_scopes_charge_the_ambient_ledger_and_remote_reader() {
    use goose_vector::ScanByteBudget;

    let remote = Arc::new(AtomicUsize::new(0));
    let bytes = remote.clone();
    let ambient = ScanByteBudget::tracked(Some(100)).with_remote_charge(Some(Arc::new(move |n| {
        bytes.fetch_add(n, Ordering::Relaxed);
        Ok(())
    })));
    let _caller = ambient.enter();
    let ctx = SessionContext::new();
    let limits = goose_io::workspace::WorkspaceLimits {
        max_scan_bytes: Some(60),
        ..Default::default()
    };
    for (cap, remaining) in [(60, 40), (40, 0)] {
        let child = ctx.workspace_budget_for_test(&limits).unwrap();
        let _scope = child.enter();
        assert_eq!(child.remaining(), Some(cap));
        assert_eq!(ambient.remaining(), Some(cap + remaining));
        ScanByteBudget::current().charge(cap as usize).unwrap();
        assert_eq!(child.remaining(), Some(0));
        assert!(child.charge(1).is_err());
        assert_eq!(ambient.remaining(), Some(remaining));
        assert_eq!(remote.load(Ordering::Relaxed), (100 - remaining) as usize);
    }
}

#[test]
fn external_storage_protects_equivalent_remote_keys_and_directory_prefixes() {
    use goose_io::workspace::TrustPosture;
    use goose_io::workspace::WorkspaceFormat;
    use goose_io::workspace::parse_str;

    let mut session = SessionContext::new();
    session
        .register_format_driver(Arc::new(CountingDriver::default()))
        .unwrap();
    let workspace = parse_str(
        "version: 1\ntables: {saved: {uri: 's3://corp/data/region.counting'}}",
        WorkspaceFormat::Yaml,
    )
    .unwrap();
    session
        .apply_workspace(&workspace, TrustPosture::TrustedHost)
        .unwrap();
    for target in [
        "s3a://corp/data/region.counting",
        "s3://corp/d%61ta",
        "s3://corp/data/region.counting/part.parquet",
    ] {
        let error = session
            .validate_write_location_for_test(target)
            .unwrap_err();
        assert!(
            error.message.contains("Workspace relation is read-only"),
            "{error}"
        );
    }
    session
        .validate_write_location_for_test("s3://corp/data/region.counting-more")
        .unwrap();
}

#[test]
fn operator_storage_credentials_follow_mount_authority_in_confined_sessions() {
    let mut baseline = SessionContext::new();
    baseline
        .apply_workspace_text(
            r#"[auth.warehouse]
type="s3"
access_key_id.literal="warehouse-id"
secret_access_key.literal="warehouse-key"
[auth.delegated]
type="s3"
access_key_id.literal="scoped-id"
secret_access_key.literal="scoped-key"
scope="s3://archive/delegated"
[catalogs.warehouse]
type="directory"
uri="s3://archive/root"
read_only=false"#,
            goose_io::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    let mut session = baseline.fork().with_restricted_runtime(true);
    session.set_location_policy(goose_io::LocationPolicy::confined(Vec::new()));
    session
        .apply_workspace_text(
            r#"[catalogs.client]
type="directory"
uri="s3://archive/root"
read_only=false"#,
            goose_io::workspace::TrustPosture::RemoteUntrusted,
        )
        .unwrap();
    let runtime = session.runtime_context();
    let root = "s3://archive/root/chunk.parquet";
    assert!(
        session
            .mount_credentials_for_test(runtime.mounts().get("warehouse").unwrap(), root)
            .unwrap()
            .for_location_now(root)
            .is_some()
    );
    assert!(
        session
            .mount_credentials_for_test(runtime.mounts().get("client").unwrap(), root)
            .unwrap()
            .is_empty()
    );
    assert!(session.credentials_for_location(root).unwrap().is_empty());
    let delegated = "s3://archive/delegated/chunk.parquet";
    assert!(
        session
            .credentials_for_location(delegated)
            .unwrap()
            .for_location_now(delegated)
            .is_some()
    );
}

#[test]
fn workspace_credentials_defaults_and_mount_authority() {
    use goose_io::workspace::TrustPosture;
    use goose_io::workspace::WorkspaceFormat;
    use goose_io::workspace::parse_str;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key");
    std::fs::write(&path, "fixture-secret\n").unwrap();
    let host = goose_ir::GlobalContext::builder_from_host()
        .env("WORKSPACE_KEY", "fixture-id")
        .build();
    let mut ctx = SessionContext::new().with_global_context(host);
    let source = format!(
        r#"
version: 1
defaults: {{catalog: demo, stage_execution_mode: batch, read_only: true}}
auth:
  store: {{type: s3, access_key_id: {{env: WORKSPACE_KEY}}, secret_access_key: {{file: '{}'}}, scope: 's3://bucket/root'}}
  api: {{type: bearer, token: {{literal: fixture-token}}}}
catalogs:
  store: {{type: directory, uri: 's3://bucket/root', auth: store}}
  lake: {{type: iceberg_rest, uri: 'https://lake.example', prefix: ref, auth: api}}
  demo: {{type: sample, dataset: tpch, sf: 0.01, seed: 24}}
"#,
        path.display()
    );
    let spec = parse_str(&source, WorkspaceFormat::Yaml).unwrap();
    ctx.apply_workspace(&spec, TrustPosture::TrustedHost)
        .unwrap();
    let runtime = ctx.runtime_context();
    assert_eq!(runtime.database(), Some("demo"));
    assert_eq!(runtime.setting("timezone"), None);
    assert_eq!(
        ctx.config().stage_execution_mode,
        goose_ir::StageExecutionMode::Batch
    );
    assert_eq!(
        runtime.mounts().get("demo").unwrap().sample().unwrap().seed,
        24
    );
    let store = runtime.mounts().get("store").unwrap();
    let creds = ctx
        .mount_credentials_for_test(store, "s3://bucket/root/x")
        .unwrap();
    assert!(!creds.is_empty());
    assert!(
        ctx.mount_credentials_for_test(store, "s3://bucket/other")
            .is_err()
    );
    let lake = runtime.mounts().get("lake").unwrap();
    assert_eq!(lake.prefix.as_deref(), Some("ref"));
    lake.rest_client(runtime.secrets()).unwrap();
    assert!(!format!("{runtime:?}").contains("fixture-"));
    assert!(
        ctx.execute_etl_sql("create temp table t as select 1")
            .is_err()
    );
    let mut restricted = ctx.fork().with_restricted_runtime(true);
    assert!(
        restricted
            .apply_workspace(&spec, TrustPosture::TrustedHost)
            .is_err()
    );
}

#[test]
fn sql_views_directory() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let mut ctx = SessionContext::new();
    let workspace = format!(
        r#"[defaults]
catalog="lake.sales"
[catalogs.lake]
type="iceberg"
uri="{}"
read_only=false"#,
        root.to_string_lossy().replace('\\', "\\\\")
    );
    ctx.edit_workspace(&workspace).unwrap();
    ctx.execute_etl_sql("CREATE VIEW v(n) AS SELECT 1 AS x")
        .unwrap();
    ctx.execute_etl_sql("CREATE VIEW IF NOT EXISTS v AS SELECT 2")
        .unwrap();
    ctx.execute_etl_sql("CREATE VIEW nested_v AS SELECT n FROM v")
        .unwrap();
    assert_eq!(
        scalar(ctx.fixture_output("SELECT n FROM nested_v").unwrap()),
        ScalarValue::Int64(1)
    );
    ctx.fixture_output("DESCRIBE v").unwrap();
    ctx.fixture_output("SHOW VIEWS FROM lake.sales").unwrap();
    for source in ["views", "tables"] {
        assert_eq!(scalar(ctx.fixture_output(&format!("SELECT COUNT(*) FROM information_schema.{source} WHERE table_type='VIEW' AND table_schema='sales'")).unwrap()),ScalarValue::Int64(2));
    }

    let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        root.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    let id = TableIdentifier {
        namespace: vec!["sales".into()],
        name: "v".into(),
    };
    let old = catalog.load_view(&id.namespace, &id.name).unwrap().unwrap();
    let mut writer = ctx.fork();
    assert!(
        writer
            .execute_etl_sql("CREATE OR REPLACE VIEW v AS SELECT n FROM nested_v")
            .is_err()
    );
    writer
        .execute_etl_sql("CREATE OR REPLACE VIEW v AS SELECT 3 AS n")
        .unwrap();
    assert_eq!(
        scalar(ctx.fixture_output("SELECT n FROM nested_v").unwrap()),
        ScalarValue::Int64(3)
    );
    let stale = goose_io::iceberg::ReplaceViewRequest::new(
        old.metadata.current_schema().unwrap().clone(),
        vec![goose_io::iceberg::ViewRepresentation::goose_sql(
            "SELECT 99 AS n",
        )],
        id.namespace.clone(),
        old.metadata.current_version().unwrap().timestamp_ms + 1,
    )
    .with_expected_etag(old.etag.unwrap());
    assert!(
        catalog
            .replace_view(&id.namespace, &id.name, stale)
            .is_err()
    );
    writer
        .execute_etl_sql("CREATE VIEW lake.other.v AS SELECT 99 AS n")
        .unwrap();
    writer
        .edit_workspace(&workspace.replace("lake.sales", "lake.other"))
        .unwrap();
    assert_eq!(
        scalar(
            writer
                .fixture_output("SELECT n FROM lake.sales.nested_v")
                .unwrap()
        ),
        ScalarValue::Int64(3)
    );
    assert!(ctx.execute_etl_sql("DROP TABLE IF EXISTS v").is_err());
    ctx.execute_etl_sql("DROP VIEW v").unwrap();
    assert!(ctx.fixture_output("SELECT * FROM v").is_err());
    ctx.execute_etl_sql("DROP VIEW IF EXISTS v").unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE managed_t (id BIGINT) WITH ('goose.managed_by' = 'gooseflow')",
    )
    .unwrap();
    assert!(
        ctx.execute_etl_sql("DROP VIEW IF EXISTS managed_t")
            .is_err()
    );
    for sql in ["DROP TABLE managed_t", "OPTIMIZE managed_t"] {
        let err = ctx.execute_etl_sql(sql).unwrap_err();
        assert!(format!("{err:?}").contains("gooseflow"), "{sql}: {err:?}");
    }
    ctx.set_write_origin(goose_ir::WriteOriginWire::Managed("gooseflow".into()));
    ctx.execute_etl_sql("CREATE OR REPLACE TABLE managed_t (id BIGINT) WITH ('owner.note'='new')")
        .unwrap();
    let mut other = ctx.fork();
    other.set_write_origin(goose_ir::WriteOriginWire::Managed("other".into()));
    assert!(
        other
            .execute_etl_sql("CREATE OR REPLACE TABLE managed_t (id BIGINT)")
            .is_err()
    );
    ctx.execute_etl_sql("DROP TABLE managed_t").unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn sql_views_scope_and_schema() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let mut ctx = SessionContext::new();
    let workspace = format!(
        r#"[defaults]
catalog="lake.sales"
[catalogs.lake]
type="iceberg"
uri="{}"
read_only=false"#,
        root.to_string_lossy().replace('\\', "\\\\")
    );
    ctx.edit_workspace(&workspace).unwrap();

    for sql in [
        "CREATE TABLE t AS SELECT 1 AS n",
        "CREATE VIEW stable AS SELECT * FROM t",
        "CREATE VIEW lake.other.t AS SELECT 2 AS n",
        "CREATE TEMP VIEW pinned AS SELECT n FROM t",
    ] {
        ctx.execute_etl_sql(sql).unwrap();
    }
    ctx.edit_workspace(&workspace.replace("lake.sales", "lake.other"))
        .unwrap();
    assert_eq!(
        scalar(ctx.fixture_output("SELECT n FROM pinned").unwrap()),
        ScalarValue::Int64(1)
    );
    ctx.edit_workspace(&workspace).unwrap();
    ctx.execute_etl_sql("CREATE TEMP VIEW t AS SELECT 42 AS n")
        .unwrap();
    assert_eq!(
        scalar(ctx.fixture_output("SELECT n FROM stable").unwrap()),
        ScalarValue::Int64(1)
    );
    ctx.execute_etl_sql("CREATE TEMP VIEW stable AS SELECT 99 AS n")
        .unwrap();
    for sql in ["SHOW VIEWS", "SHOW VIEWS FROM lake.sales"] {
        let SqlOutput::Rows { batches, .. } = ctx.fixture_output(sql).unwrap() else {
            panic!("expected views")
        };
        assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 4);
    }
    ctx.execute_etl_sql("DROP VIEW stable").unwrap();
    assert_eq!(
        scalar(ctx.fixture_output("SELECT n FROM stable").unwrap()),
        ScalarValue::Int64(1)
    );
    ctx.execute_etl_sql("DROP TEMP VIEW t").unwrap();
    ctx.execute_etl_sql("DROP TEMP VIEW IF EXISTS t").unwrap();
    assert!(
        ctx.execute_etl_sql("CREATE OR REPLACE VIEW t AS SELECT 8 AS n")
            .is_err()
    );
    let mut limited = ctx.fork();
    limited.set_catalog_filter(|name, _, _, _| name != "lake.other.t");
    assert!(
        limited
            .execute_etl_sql("CREATE VIEW lake.other.denied AS SELECT * FROM t")
            .is_err()
    );
    ctx.execute_etl_sql("CREATE VIEW lake.other.allowed AS SELECT * FROM t")
        .unwrap();
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT n FROM lake.other.allowed")
                .unwrap()
        ),
        ScalarValue::Int64(2)
    );
    ctx.execute_etl_sql("CREATE VIEW evolving AS SELECT CAST(1 AS INTEGER) AS n")
        .unwrap();
    ctx.execute_etl_sql("CREATE VIEW projection AS SELECT * FROM evolving")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP VIEW temp_projection AS SELECT * FROM evolving")
        .unwrap();
    for sql in [
        "CREATE VIEW named (x) AS SELECT * FROM evolving",
        "CREATE TEMP VIEW temp_named (x) AS SELECT * FROM evolving",
        "CREATE VIEW reset_names (x) AS SELECT * FROM evolving",
        "CREATE OR REPLACE VIEW reset_names AS SELECT * FROM evolving",
        "CREATE OR REPLACE VIEW evolving AS SELECT CAST(5000000000 AS BIGINT) AS changed",
    ] {
        ctx.execute_etl_sql(sql).unwrap();
    }
    for name in ["projection", "temp_projection"] {
        assert_eq!(
            scalar(
                ctx.fixture_output(&format!("SELECT n FROM {name}"))
                    .unwrap()
            ),
            ScalarValue::Int64(5000000000)
        );
    }
    ctx.execute_etl_sql("CREATE OR REPLACE VIEW evolving AS SELECT 'text' AS changed")
        .unwrap();

    for (name, col) in [
        ("projection", "n"),
        ("temp_projection", "n"),
        ("named", "x"),
        ("temp_named", "x"),
    ] {
        assert_eq!(
            scalar(
                ctx.fixture_output(&format!("SELECT {col} FROM {name}"))
                    .unwrap()
            ),
            ScalarValue::Utf8("text".into())
        );
    }
    ctx.execute_etl_sql("CREATE OR REPLACE VIEW evolving AS SELECT 1 AS n, 2 AS m")
        .unwrap();
    for name in ["projection", "temp_projection", "reset_names"] {
        assert_eq!(
            scalar(
                ctx.fixture_output(&format!("SELECT m FROM {name}"))
                    .unwrap()
            ),
            ScalarValue::Int64(2)
        );
    }
    for name in ["named", "temp_named"] {
        let Err(err) = ctx.fixture_output(&format!("SELECT * FROM {name}")) else {
            panic!("expected schema mismatch")
        };
        assert!(format!("{err:?}").contains("re-create the view"), "{err:?}");
    }
    let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        root.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    let mut id = TableIdentifier {
        namespace: vec!["sales".into()],
        name: "stable".into(),
    };
    let md = catalog
        .load_view(&id.namespace, &id.name)
        .unwrap()
        .unwrap()
        .metadata;
    let mut req = goose_io::iceberg::CreateViewRequest::new(
        md.current_schema().unwrap().clone(),
        vec![goose_io::iceberg::ViewRepresentation::goose_sql(
            "SELECT 1 AS n",
        )],
        id.namespace.clone(),
        md.current_version().unwrap().timestamp_ms,
    );
    req.properties
        .insert("goose.managed_by".into(), "writer_a".into());
    id.name = "owned".into();
    catalog.create_view(&id.namespace, &id.name, req).unwrap();
    for sql in [
        "DROP VIEW owned",
        "CREATE OR REPLACE VIEW owned AS SELECT 3 AS n",
    ] {
        let err = ctx.execute_etl_sql(sql).unwrap_err();
        assert!(format!("{err:?}").contains("writer_a"), "{err:?}");
    }
    ctx.set_write_origin(goose_ir::WriteOriginWire::Managed("writer_a".into()));
    ctx.execute_etl_sql("CREATE OR REPLACE VIEW owned AS SELECT 3 AS n")
        .unwrap();
    ctx.execute_etl_sql(
        "CREATE VIEW tagged WITH ('comment'='old', 'custom.key'=42) AS SELECT 1 AS n",
    )
    .unwrap();
    ctx.execute_etl_sql("CREATE OR REPLACE VIEW tagged WITH ('comment'='new') AS SELECT 2 AS n")
        .unwrap();
    id.name = "tagged".into();
    let props = catalog
        .load_view(&id.namespace, &id.name)
        .unwrap()
        .unwrap()
        .metadata
        .properties;
    assert_eq!(props["goose.managed_by"], "writer_a");
    assert_eq!(props["custom.key"], "42");
    assert_eq!(props["comment"], "new");
    for sql in [
        "CREATE VIEW rejected WITH ('goose.managed_by'='other') AS SELECT 1 AS n",
        "CREATE OR REPLACE VIEW tagged WITH ('goose.managed_by'='other') AS SELECT 1 AS n",
    ] {
        assert!(ctx.execute_etl_sql(sql).is_err());
    }
    for origin in [
        goose_ir::WriteOriginWire::Adhoc,
        goose_ir::WriteOriginWire::Managed("other".into()),
    ] {
        let mut other = ctx.fork();
        other.set_write_origin(origin);
        for stmt in [
            "CREATE OR REPLACE VIEW tagged AS SELECT 0 AS n",
            "DROP VIEW tagged",
        ] {
            assert!(other.execute_etl_sql(stmt).is_err());
        }
    }
    ctx.execute_etl_sql("DROP VIEW tagged").unwrap();
    ctx.execute_etl_sql("DROP VIEW owned").unwrap();
    ctx.execute_etl_sql("DROP TABLE t").unwrap();
    assert!(ctx.fixture_output("SELECT * FROM t").is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn sql_ux_projection_names_temp_view_local_paths_and_six_functions() {
    let mut ctx = SessionContext::new();

    // 1. Unaliased projection column names preserve user AST expressions.
    let SqlOutput::Rows {
        schema, batches, ..
    } = ctx
        .fixture_output("SELECT DATE '2024-01-01' + 1, current_date - 7, 1::text")
        .unwrap()
    else {
        panic!("expected rows");
    };
    let col_names: Vec<&str> = schema.fields().iter().map(|f| f.name.as_str()).collect();
    assert_eq!(
        col_names,
        ["DATE '2024-01-01' + 1", "CURRENT_DATE - 7", "1::TEXT"]
    );
    assert_eq!(
        batches[0].column(2).get_scalar(0),
        ScalarValue::Utf8("1".into())
    );

    // 2. CREATE TEMP VIEW on local file path obeys session local path policy.
    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("items.parquet");
    let path_str = parquet_path.to_str().unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 10 AS id, 'goose' AS label UNION ALL SELECT 20, 'duck') TO '{path_str}'"
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "CREATE TEMP VIEW local_tv AS SELECT id, label FROM '{path_str}'"
    ))
    .unwrap();
    assert_eq!(
        scalar(ctx.fixture_output("SELECT SUM(id) FROM local_tv").unwrap()),
        ScalarValue::Int64(30)
    );

    // Restricted sandbox (local paths disabled) blocks CREATE TEMP VIEW on local paths.
    let mut confined =
        SessionContext::new().with_location_policy(goose_io::LocationPolicy::confined(Vec::new()));
    let confined_err = confined
        .execute_etl_sql(&format!(
            "CREATE TEMP VIEW blocked_tv AS SELECT * FROM '{path_str}'"
        ))
        .unwrap_err();
    assert_eq!(confined_err.code, goose_ir::ErrorCode::AccessDenied);

    // [access] catalog_filter denying ad-hoc local paths blocks CREATE TEMP VIEW too.
    let mut filtered = SessionContext::new();
    filtered.set_catalog_filter(|_, _, _, _| false);
    let filtered_err = filtered
        .execute_etl_sql(&format!(
            "CREATE TEMP VIEW denied_tv AS SELECT * FROM '{path_str}'"
        ))
        .unwrap_err();
    assert_eq!(filtered_err.code, goose_ir::ErrorCode::AccessDenied);

    // Persisted CREATE VIEW still rejects local paths.
    let view_err = ctx
        .execute_etl_sql(&format!(
            "CREATE VIEW persisted_v AS SELECT * FROM '{path_str}'"
        ))
        .unwrap_err();
    assert_eq!(view_err.code, goose_ir::ErrorCode::InvalidSql);

    // 3a. `//` integer division (int, decimal, float truncation + division by zero).
    assert_eq!(
        scalar(ctx.fixture_output("SELECT 7 // 2").unwrap()),
        ScalarValue::Int64(3)
    );
    assert_eq!(
        scalar(ctx.fixture_output("SELECT -7 // 2").unwrap()),
        ScalarValue::Int64(-3)
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT CAST(7.5 // 2.0 AS BIGINT)")
                .unwrap()
        ),
        ScalarValue::Int64(3)
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT CAST(-7.5 // 2.0 AS BIGINT)")
                .unwrap()
        ),
        ScalarValue::Int64(-3)
    );
    assert_eq!(
        scalar(ctx.fixture_output("SELECT 7.5e0 // 2.0e0").unwrap()),
        ScalarValue::Float64(3.0)
    );
    assert_eq!(
        scalar(ctx.fixture_output("SELECT -7.5e0 // 2.0e0").unwrap()),
        ScalarValue::Float64(-3.0)
    );
    assert_eq!(
        scalar(ctx.fixture_output("SELECT -1.5e0 // 2.0e0").unwrap()),
        ScalarValue::Float64(0.0)
    );
    for div_zero_sql in [
        "SELECT 7 // 0",
        "SELECT 7.5 // 0.0",
        "SELECT 7.5e0 // 0.0e0",
        "SELECT CAST(7.5 AS FLOAT) // CAST(0.0 AS FLOAT)",
    ] {
        let err = ctx.fixture_output(div_zero_sql).unwrap_err();
        assert_eq!(
            err.code,
            goose_ir::ErrorCode::DivisionByZero,
            "{div_zero_sql}"
        );
    }

    // 3b. `list_contains(list, elem)` aligned with `array_contains`.
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT list_contains([1, 2, 3], 2)")
                .unwrap()
        ),
        ScalarValue::Boolean(true)
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT list_contains([1, 2, 3], 9)")
                .unwrap()
        ),
        ScalarValue::Boolean(false)
    );
    assert!(scalar(ctx.fixture_output("SELECT list_contains(NULL, 1)").unwrap()).is_null());
    assert!(
        scalar(
            ctx.fixture_output("SELECT list_contains([1, 2], NULL)")
                .unwrap()
        )
        .is_null()
    );

    // 3c. `epoch(x)` aligned with `EXTRACT(EPOCH FROM x)` across TIMESTAMP, TIMESTAMPTZ, DATE,
    // INTERVAL.
    for (expr, expected) in [
        ("TIMESTAMP '1970-01-01 00:00:01.5'", 1.5_f64),
        ("TIMESTAMPTZ '1970-01-01 00:01:00+00:00'", 60.0_f64),
        ("DATE '1970-01-02'", 86400.0_f64),
        ("INTERVAL '1 hour'", 3600.0_f64),
        ("INTERVAL '1 day 2 hours 30 minutes'", 95400.0_f64),
        ("INTERVAL '500 millisecond'", 0.5_f64),
        ("-INTERVAL '10 seconds'", -10.0_f64),
        ("INTERVAL '1 month'", 2_592_000.0_f64),
    ] {
        let from_fn = scalar(
            ctx.fixture_output(&format!("SELECT epoch({expr})"))
                .unwrap(),
        );
        let from_extract = scalar(
            ctx.fixture_output(&format!("SELECT EXTRACT(EPOCH FROM {expr})"))
                .unwrap(),
        );
        assert_eq!(from_fn, ScalarValue::Float64(expected), "{expr}");
        assert_eq!(from_fn, from_extract, "{expr}");
    }
    assert!(
        scalar(
            ctx.fixture_output("SELECT epoch(CAST(NULL AS TIMESTAMP))")
                .unwrap()
        )
        .is_null()
    );

    // 3d. `bit_and` / `bit_or` / `bit_xor` across widths, NULLs, and empty sets.
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT bit_and(x) FROM (VALUES (6), (3), (NULL)) t(x)")
                .unwrap()
        ),
        ScalarValue::Int64(2)
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT bit_or(x) FROM (VALUES (4), (2), (NULL)) t(x)")
                .unwrap()
        ),
        ScalarValue::Int64(6)
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT bit_xor(x) FROM (VALUES (6), (3), (NULL)) t(x)")
                .unwrap()
        ),
        ScalarValue::Int64(5)
    );
    assert!(
        scalar(
            ctx.fixture_output("SELECT bit_and(CAST(NULL AS BIGINT)) FROM (VALUES (1), (2)) t(x)")
                .unwrap()
        )
        .is_null()
    );
    assert!(
        scalar(
            ctx.fixture_output("SELECT bit_and(x) FROM (VALUES (1)) t(x) WHERE x > 10")
                .unwrap()
        )
        .is_null()
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT bit_and(CAST(x AS TINYINT)) FROM (VALUES (7), (3)) t(x)")
                .unwrap()
        ),
        ScalarValue::Int8(3)
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT bit_and(CAST(x AS SMALLINT)) FROM (VALUES (14), (6)) t(x)")
                .unwrap()
        ),
        ScalarValue::Int16(6)
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT bit_and(CAST(x AS INT)) FROM (VALUES (15), (9)) t(x)")
                .unwrap()
        ),
        ScalarValue::Int32(9)
    );
    assert_eq!(
        scalar(
            ctx.fixture_output("SELECT bit_and(CAST(x AS UINT)) FROM (VALUES (15), (10)) t(x)")
                .unwrap()
        ),
        ScalarValue::UInt32(10)
    );

    // 3e. `quantile_cont(x, q)` scalar and array forms aligned with `PERCENTILE_CONT`.
    let q_scalar = scalar(
        ctx.fixture_output(
            "SELECT quantile_cont(x, 0.25) FROM (VALUES (10), (20), (30), (40)) t(x)",
        )
        .unwrap(),
    );
    let p_scalar = scalar(
        ctx.fixture_output(
            "SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY x) FROM (VALUES (10), (20), (30), (40)) t(x)",
        )
        .unwrap(),
    );
    assert_eq!(q_scalar, ScalarValue::Float64(17.5));
    assert_eq!(q_scalar, p_scalar);
    let q_arr = scalar(
        ctx.fixture_output(
            "SELECT to_json(quantile_cont(x, [0.25, 0.5, 0.75])) FROM (VALUES (10), (20), (30), (40)) t(x)",
        )
        .unwrap(),
    );
    assert_eq!(q_arr, ScalarValue::Utf8("[17.5,25.0,32.5]".into()));
    assert!(
        scalar(
            ctx.fixture_output("SELECT quantile_cont(x, 0.5) FROM (VALUES (1)) t(x) WHERE x > 10")
                .unwrap()
        )
        .is_null()
    );
    assert!(
        scalar(
            ctx.fixture_output(
                "SELECT quantile_cont(x, [0.25, 0.75]) FROM (VALUES (1)) t(x) WHERE x > 10"
            )
            .unwrap()
        )
        .is_null()
    );

    // 3f. `json_extract_string(json, path)` returning VARCHAR or SQL NULL.
    assert_eq!(
        scalar(
            ctx.fixture_output(r#"SELECT json_extract_string('{"a":{"b":"hello"}}', '$.a.b')"#)
                .unwrap()
        ),
        ScalarValue::Utf8("hello".into())
    );
    assert_eq!(
        scalar(
            ctx.fixture_output(
                r#"SELECT json_extract_string(PARSE_JSON('{"n":42,"ok":true}'), '$.n')"#
            )
            .unwrap()
        ),
        ScalarValue::Utf8("42".into())
    );
    assert!(
        scalar(
            ctx.fixture_output(r#"SELECT json_extract_string('{"a":null}', '$.a')"#)
                .unwrap()
        )
        .is_null()
    );
    assert!(
        scalar(
            ctx.fixture_output(r#"SELECT json_extract_string('{"a":"hi"}', '$.missing')"#)
                .unwrap()
        )
        .is_null()
    );

    drop(dir);
}
