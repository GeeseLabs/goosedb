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

use std::path::Path;
use std::sync::OnceLock;

use goose_control::batches_to_json_rows;
use goose_control::catalog::FieldDto;
use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_test_utils::Comparison;
use goose_test_utils::comparison::FloatIdentity;
use goose_test_utils::comparison::compare_values;
use serde_json::Value;
use serde_json::json;

use crate::common::start_local_worker;
use crate::common::test_dir::TestDir;

const MOUNT_TPCH: &str = r#"[defaults]
catalog="tpch"
[catalogs.tpch]
type="sample"
dataset="tpch"
sf=0.01"#;
const LOAD_TPCH: &str = "CALL load_sample('tpch', sf = 0.01)";

type QuerySignature = (Vec<FieldDto>, Vec<String>);

fn attach_warehouse(path: &Path) -> String {
    let kind = if path.is_dir() { "directory" } else { "goose" };
    format!(
        "[defaults]\ncatalog='warehouse'\n[catalogs.warehouse]\ntype='{kind}'\nuri={}\nread_only=false",
        serde_json::to_string(path).unwrap()
    )
}

fn assert_load_output(output: SqlOutput) {
    let SqlOutput::Rows {
        schema, batches, ..
    } = output
    else {
        panic!("expected a sample import summary");
    };
    let (fields, rows, count, truncated) = batches_to_json_rows(&schema, &batches, usize::MAX);
    let names: Vec<_> = fields.iter().map(|field| field.name.as_str()).collect();
    assert_eq!(names, ["table_name", "rows", "format", "bytes", "status"]);
    assert_eq!(count, 8);
    assert!(!truncated);
    let expected = [
        ("region", 5),
        ("nation", 25),
        ("supplier", 100),
        ("customer", 1_500),
        ("part", 2_000),
        ("partsupp", 8_000),
        ("orders", 15_000),
        ("lineitem", 60_000),
    ];
    for (name, count) in expected {
        assert!(
            rows.iter()
                .any(|row| row[0] == json!(name) && row[1] == json!(count)),
            "missing import summary for {name}: {rows:?}"
        );
    }
}

fn run_tpch(ctx: &SessionContext, label: &str, expected_workers: &[String]) -> Vec<QuerySignature> {
    (1..=22)
        .map(|number| {
            let sql = format!("CALL sample_query('tpch', {number})");
            let SqlOutput::Rows {
                schema,
                batches,
                profile,
            } = ctx
                .fork()
                .execute_etl_sql(&sql)
                .unwrap_or_else(|err| panic!("{label}, {sql}: {err:?}"))
            else {
                panic!("{label}, {sql}: expected rows");
            };
            let (fields, rows, count, truncated) =
                batches_to_json_rows(&schema, &batches, usize::MAX);
            assert!(count > 0 && !truncated, "{label}, {sql}: empty result");
            for worker in expected_workers {
                assert!(
                    profile.stage_telemetry.iter().any(|stage| {
                        stage
                            .worker_samples
                            .iter()
                            .any(|sample| &sample.worker_addr == worker)
                    }),
                    "{label}, {sql}: no stage on worker {worker}"
                );
            }
            let mut rows: Vec<_> = rows
                .into_iter()
                .map(|row| serde_json::to_string(&row).unwrap())
                .collect();
            // SQL leaves the order of ties unspecified.
            rows.sort_unstable();
            (fields, rows)
        })
        .collect()
}

fn assert_same_tpch(label: &str, expected: &[QuerySignature], actual: &[QuerySignature]) {
    assert_eq!(expected.len(), actual.len());
    for (index, (expected, actual)) in expected.iter().zip(actual).enumerate() {
        assert_eq!(expected, actual, "{label}, TPC-H query {}", index + 1);
    }
}

fn tpch_config(drivers: usize) -> ExecutionConfig {
    ExecutionConfig::default()
        .with_num_drivers(drivers)
        .with_morsel_size(512)
}

/// Single-threaded results over the built-in catalog, computed once for all storage tests.
fn tpch_reference() -> &'static [QuerySignature] {
    static REFERENCE: OnceLock<Vec<QuerySignature>> = OnceLock::new();
    REFERENCE.get_or_init(|| {
        let ctx = SessionContext::with_config(tpch_config(1));
        run_tpch(&ctx, "single-threaded, built-in catalog", &[])
    })
}

/// Checks all 22 queries over one storage form against the reference in every execution mode.
/// `prepare` makes the tables visible to a fresh session.
fn assert_tpch_in_all_execution_modes(source: &str, prepare: impl Fn(&mut SessionContext)) {
    let workers = [start_local_worker(2), start_local_worker(2)];
    let addrs: Vec<_> = workers.iter().map(|worker| worker.addr()).collect();
    let tcp = ExecutionMode::DistributedTcp {
        worker_addrs: addrs.clone(),
    };
    for (label, drivers, mode, expected_workers) in [
        ("single-threaded", 1, ExecutionMode::Local, &[][..]),
        ("morsel-parallel", 4, ExecutionMode::Local, &[][..]),
        ("two TCP workers", 2, tcp, addrs.as_slice()),
    ] {
        let mut ctx = SessionContext::with_config(tpch_config(drivers).with_execution_mode(mode));
        prepare(&mut ctx);
        let label = format!("{label}, {source}");
        let actual = run_tpch(&ctx, &label, expected_workers);
        assert_same_tpch(&label, tpch_reference(), &actual);
    }
}

fn attach(ctx: &mut SessionContext, workspace: &str) {
    ctx.apply_workspace(
        &crate::common::workspace(workspace),
        goose_io::workspace::TrustPosture::TrustedHost,
    )
    .unwrap();
}

#[test]
fn sample_tpch_queries_match_over_the_built_in_catalog() {
    assert_tpch_in_all_execution_modes("built-in catalog", |_| {});
}

#[test]
fn sample_tpch_queries_match_over_a_virtual_mount() {
    assert_tpch_in_all_execution_modes("virtual mount", |ctx| attach(ctx, MOUNT_TPCH));
}

#[test]
fn sample_tpch_queries_match_over_temporary_tables() {
    assert_tpch_in_all_execution_modes("temporary tables", |ctx| {
        assert_load_output(ctx.execute_etl_sql(LOAD_TPCH).unwrap());
    });
}

#[test]
fn sample_tpch_queries_match_over_a_reopened_goose_directory() {
    let dir = TestDir::new("sample-tpch-goose");
    let location = dir.path().to_str().unwrap().replace('\'', "''");
    let load =
        format!("CALL load_sample('tpch', sf = 0.01, format = 'goose', location = '{location}')");
    assert_load_output(SessionContext::new().execute_etl_sql(&load).unwrap());
    let workspace = attach_warehouse(dir.path());
    assert_tpch_in_all_execution_modes("reopened .goose directory", |ctx| attach(ctx, &workspace));
}

#[test]
fn sample_tpch_queries_match_over_a_reopened_directory() {
    let dir = TestDir::new("sample-tpch-directory");
    let workspace = attach_warehouse(dir.path());
    let mut writer = SessionContext::new();
    attach(&mut writer, &workspace);
    assert_load_output(writer.execute_etl_sql(LOAD_TPCH).unwrap());
    drop(writer);
    assert_tpch_in_all_execution_modes("reopened directory", |ctx| attach(ctx, &workspace));
}

#[test]
fn sample_coordinator_commits_durable_and_temp_sinks_and_reports_catalog_kind() {
    use goose_control::ControlPlane;
    use goose_control::ControlPlaneConfig;
    use goose_control::RoutingMode;
    use goose_control::TableKind;

    let dir = TestDir::new("sample-coordinator");
    let warehouse = dir.join("lake");
    std::fs::create_dir(&warehouse).unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "cli".into(),
        warehouse_dir: Some(warehouse.clone()),
        scale_out_threshold_bytes: 0,
        allow_local_paths: true,
        ..Default::default()
    });
    let workers = [start_local_worker(2), start_local_worker(2)];
    for (index, worker) in workers.iter().enumerate() {
        control
            .register_worker(format!("sample-{index}"), worker.addr(), None, 2)
            .unwrap();
    }

    let import = control
        .execute_sql(
            "CALL load_sample('tpch', sf = 0.02, tables = ('region', 'lineitem'))",
            Some(10),
        )
        .unwrap();
    assert_eq!(import.rows[0][4], json!("loaded"));
    assert_eq!(import.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(import.rows[0][2], json!("iceberg"));
    assert_eq!(import.rows[1][1], json!(120_000));
    assert!(warehouse.join("lineitem/metadata").is_dir());
    let (lineitem, _) = control.describe_catalog_table("lineitem").unwrap();
    assert_eq!(lineitem.kind, TableKind::Iceberg);
    assert_eq!(lineitem.estimated_rows, Some(120_000));

    let import = control
        .execute_sql(
            "CALL load_sample('telemetry', sf = 0.01, table = 'users', temp = true)",
            Some(10),
        )
        .unwrap();
    assert_eq!(import.rows[0][4], json!("loaded"));
    assert_eq!(import.rows[0][1], json!(500));
    let (users, _) = control.describe_catalog_table("users").unwrap();
    assert_eq!(users.kind, TableKind::Temp);

    let location = dir.join("qualified.goose");
    let location = location.to_str().unwrap().replace('\'', "''");
    let import = control
        .execute_sql(
            &format!(
                "CALL load_sample('tpch', sf = 0.01, table = 'nation', schema = 'demo', location = '{location}')"
            ),
            Some(10),
        )
        .unwrap();
    assert_eq!(import.rows[0][4], json!("loaded"));
    assert_eq!(import.rows[0][0], json!("demo.nation"));
    let query = control
        .execute_sql("SELECT count(*) FROM demo.nation", Some(10))
        .unwrap();
    assert_eq!(query.rows[0][0], json!(25));

    crate::common::edit_workspace(
        &control,
        r#"[catalogs.demo_market]
type="sample"
dataset="market"
seed=42
sf=0.01"#,
    );
    for name in [
        "demo_market.instruments",
        "demo_market.main.instruments",
        "demo_market.default.instruments",
    ] {
        let (record, _) = control.describe_catalog_table(name).unwrap();
        assert_eq!(record.kind, TableKind::Sample);
        assert_eq!(record.location, "sample://market?sf=0.01&seed=42");
        assert!(record.paths.is_empty());
    }
    assert!(
        control
            .describe_catalog_table("demo_market.other.instruments")
            .is_err()
    );
    let error = control
        .execute_sql("OPTIMIZE TABLE demo_market.instruments", None)
        .unwrap_err();
    assert!(
        error.message.contains("Cannot optimize a sample table")
            || error.message.contains("read-only"),
        "{error}"
    );
}

#[test]
fn sample_coordinator_load_after_detaching_virtual_warehouse_uses_temp() {
    use goose_control::ControlPlane;
    use goose_control::ControlPlaneConfig;
    use goose_control::TableKind;

    let warehouse = "sample://tpch?sf=0.01";
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "cli".into(),
        allow_local_paths: true,
        warehouse_location: Some(warehouse.to_owned()),
        ..Default::default()
    });
    control.reload_workspace(Some(warehouse), None).unwrap();
    let session = control.session_overlay();
    crate::common::edit_workspace(&session, "{}");
    let import = session
        .execute_sql(
            "CALL load_sample('tpch', sf = 0.01, table = 'region')",
            Some(10),
        )
        .unwrap();
    assert_eq!(import.rows[0][4], json!("loaded"));
    let (region, _) = session.describe_catalog_table("region").unwrap();
    assert_eq!(region.kind, TableKind::Temp);
    assert_eq!(region.estimated_rows, Some(5));
}

#[test]
fn sample_coordinator_preflights_all_conflicts_before_writing() {
    use goose_control::ControlPlane;
    use goose_control::ControlPlaneConfig;

    let dir = TestDir::new("sample-conflict");
    let control = ControlPlane::new(ControlPlaneConfig {
        warehouse_dir: Some(dir.path().to_owned()),
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .execute_sql(
            "CALL load_sample('tpch', sf = 0.01, table = 'nation')",
            None,
        )
        .unwrap();

    let error = control
        .execute_sql(
            "CALL load_sample('tpch', sf = 0.01, tables = ('region', 'nation'))",
            None,
        )
        .unwrap_err();
    assert!(
        error.message.contains("Table 'nation' already exists"),
        "{error}"
    );
    assert!(!dir.join("region").exists());
    assert!(control.describe_catalog_table("region").is_err());

    let report = control
        .execute_sql(
            "CALL load_sample('tpch', sf = 0.01, tables = ('region', 'nation'), if_not_exists = true)",
            Some(10),
        )
        .unwrap();
    assert_eq!(report.rows[0][4], json!("loaded"));
    assert_eq!(report.rows[1][4], json!("skipped"));
    assert!(dir.join("region/metadata").is_dir());
}

/// The stored answers come from an independent engine whose AVG over decimals rounds twice.
/// This engine divides the exact decimal sum once, so its average is the correctly rounded
/// quotient (for example q01 `avg_qty`, 407113 / 14711, is 27.674053429406566), and the stored
/// answer can be one ULP away from it.
const REFERENCE_DOUBLE: Comparison = Comparison::Ulp {
    max: 1,
    justification: "the independent reference engine rounds decimal averages twice and can \
                    differ by one ULP from the correctly rounded quotient this engine returns",
};

/// Compares one result cell with the independent reference answer. Exact values (integers,
/// decimals as their text, dates and strings) must match the reference text, and a DOUBLE
/// result must be a JSON number within [`REFERENCE_DOUBLE`] of the reference float.
fn cell_matches(data_type: &DataType, actual: &Value, reference: &Value) -> bool {
    match (data_type, actual.as_f64(), reference.as_f64()) {
        (DataType::Float64, Some(actual), Some(reference)) => compare_values(
            &ScalarValue::Float64(reference),
            &ScalarValue::Float64(actual),
            REFERENCE_DOUBLE,
            FloatIdentity::Sql,
        )
        .is_ok(),
        _ => actual == reference,
    }
}

#[test]
fn original_tpch_queries_match_independent_answers() {
    let reference: std::collections::BTreeMap<String, Vec<Vec<Value>>> =
        serde_json::from_str(include_str!("subqueries/sf001-reference.json")).unwrap();
    assert_eq!(reference.len(), 22);
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(
        &crate::common::workspace(MOUNT_TPCH),
        goose_io::workspace::TrustPosture::TrustedHost,
    )
    .unwrap();
    for number in 1..=22 {
        let sql = format!("CALL sample_query('tpch', {number})");
        let SqlOutput::Rows {
            schema, batches, ..
        } = ctx
            .fork()
            .execute_etl_sql(&sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
        else {
            panic!("expected rows for {sql}")
        };
        let (_, rows, _, truncated) = batches_to_json_rows(&schema, &batches, usize::MAX);
        let types: Vec<&DataType> = schema.fields.iter().map(|f| &f.data_type).collect();
        let mut expected = reference[&format!("q{number:02}")].clone();
        assert!(!truncated);
        assert_eq!(rows.len(), expected.len(), "{sql} row count");
        // Remove each matched row once. ORDER BY may leave ties among equal groups.
        for row in rows {
            let index = expected
                .iter()
                .position(|other| {
                    row.len() == other.len()
                        && row.iter().zip(other).zip(&types).all(
                            |((actual, reference), data_type)| {
                                cell_matches(data_type, actual, reference)
                            },
                        )
                })
                .unwrap_or_else(|| {
                    panic!(
                        "{sql}: unmatched row {row:?} with types {types:?}, sample expected {:?}",
                        expected.first()
                    )
                });
            expected.swap_remove(index);
        }
    }
}
