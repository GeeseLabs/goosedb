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

//! Consolidated behavioral and negative-boundary contract tests for:
//! 1. CAS `GenericTablePointer.schema` persistence on `USING jsonl | csv`, bare-file schema-only
//!    text DDL rejection, and Goose `PARTITION BY` diagnostic wording.
//! 2. `AccessDenied` (`Cannot write into read-only catalog '<name>'`) on local writes to `read_only
//!    = true` mounted catalogs.
//! 3. `SUMMARIZE` on non-UTF8 `BINARY` columns.
//! 4. PG/BI compatibility scalar functions (`current_database`, `current_schema`,
//!    `current_schemas`, `current_setting`) and built-in read-only `pg_catalog.*` views.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_dataframe::DataFrameError;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_session::SessionContext;
use goose_session::context::SqlOutput;
use goose_sql::RemoteRewriteContext;
use goose_sql::prepare_remote_sql;

fn query_output(ctx: &mut SessionContext, sql: &str) -> (Schema, Vec<Vec<ScalarValue>>) {
    let SqlOutput::Rows {
        batches, schema, ..
    } = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|err| panic!("SQL failed: {sql}\nerror: {err}"))
    else {
        panic!("Expected rows for SQL: {sql}");
    };
    let mut out = Vec::new();
    for batch in &batches {
        for row_idx in 0..batch.num_rows {
            out.push(batch.get_row(row_idx));
        }
    }
    (schema, out)
}

fn query_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    query_output(ctx, sql).1
}

fn utf8(s: &str) -> ScalarValue {
    ScalarValue::Utf8(s.to_owned())
}

fn escaped_path(path: &std::path::Path) -> String {
    path.to_string_lossy().replace('\\', "\\\\")
}

fn apply_toml(ctx: &mut SessionContext, toml: &str) {
    let spec = WorkspaceSpec::parse(toml).unwrap();
    ctx.apply_workspace(&spec, TrustPosture::TrustedHost)
        .unwrap();
}

#[test]
fn cas_generic_jsonl_and_csv_persist_typed_schemas_across_empty_and_populated_lifecycles() {
    let root = tempfile::tempdir().unwrap();
    let lake_dir = root.path().join("lake");
    std::fs::create_dir_all(&lake_dir).unwrap();

    let mut ctx = SessionContext::new();
    apply_toml(
        &mut ctx,
        &format!(
            "[catalogs.lake]\ntype = \"cas\"\nuri = \"{}\"\nread_only = false\n",
            escaped_path(&lake_dir)
        ),
    );
    ctx.execute_etl_sql("CREATE SCHEMA lake.s").unwrap();

    // Self-describing Parquet pointer keeps `"schema"` omitted on the wire.
    ctx.execute_etl_sql("CREATE TABLE lake.s.pq_tbl (id BIGINT NOT NULL) USING parquet")
        .unwrap();
    let pq_ptr_raw =
        std::fs::read_to_string(lake_dir.join("_catalog/tables/s/pq_tbl.json")).unwrap();
    assert!(!pq_ptr_raw.contains("\"schema\""), "{pq_ptr_raw}");
    let adapter =
        S3CasCatalogAdapter::open(lake_dir.to_str().unwrap(), Default::default()).unwrap();
    assert!(
        adapter
            .load_generic_table(&["s".into()], "pq_tbl")
            .unwrap()
            .unwrap()
            .pointer
            .schema()
            .is_none()
    );

    for fmt in ["jsonl", "csv"] {
        let tbl = format!("events_{fmt}");
        let qualified = format!("lake.s.{tbl}");
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE {qualified} (\
                id BIGINT NOT NULL, \
                u64 UINT64, \
                amt DECIMAL(10, 2), \
                active BOOLEAN, \
                d DATE, \
                ts TIMESTAMP, \
                note VARCHAR, \
                raw BINARY, \
                meta VARIANT\
            ) USING {fmt}"
        ))
        .unwrap();

        // Pointer JSON persists `schema` specs.
        let ptr_path = lake_dir.join(format!("_catalog/tables/s/{tbl}.json"));
        let ptr_raw = std::fs::read_to_string(&ptr_path).unwrap();
        assert!(ptr_raw.contains("\"schema\""), "{ptr_raw}");
        assert_eq!(
            adapter
                .load_generic_table(&["s".into()], &tbl)
                .unwrap()
                .unwrap()
                .pointer
                .schema()
                .unwrap()
                .len(),
            9
        );

        // 1. Empty table (0-byte .jsonl / header-only .csv): SELECT, DESCRIBE, system.columns,
        //    information_schema.columns, and pg_catalog.pg_attribute preserve exact declared types.
        let (empty_schema, empty_rows) =
            query_output(&mut ctx, &format!("SELECT * FROM {qualified}"));
        assert!(empty_rows.is_empty());
        let expected_types = [
            ("id", DataType::Int64, false),
            ("u64", DataType::UInt64, true),
            ("amt", DataType::Decimal(10, 2), true),
            ("active", DataType::Boolean, true),
            ("d", DataType::Date32, true),
            ("ts", DataType::TimestampMicros, true),
            ("note", DataType::Utf8, true),
            ("raw", DataType::Binary, true),
            ("meta", DataType::Variant, true),
        ];
        for (field, (exp_name, exp_dt, exp_null)) in
            empty_schema.fields().iter().zip(expected_types.iter())
        {
            assert_eq!(field.name, *exp_name);
            assert_eq!(&field.data_type, exp_dt);
            assert_eq!(field.nullable, *exp_null);
        }

        let desc_rows = query_rows(&mut ctx, &format!("DESCRIBE {qualified}"));
        assert_eq!(
            desc_rows[0],
            vec![
                utf8("id"),
                utf8("BIGINT"),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(false),
            ]
        );
        assert_eq!(desc_rows[2][1], utf8("DECIMAL(10,2)"));
        assert_eq!(desc_rows[5][1], utf8("TIMESTAMP"));

        let sys_cols = query_rows(
            &mut ctx,
            &format!(
                "SELECT column_name, data_type, is_nullable FROM system.columns \
                 WHERE catalog_name = 'lake' AND schema_name = 's' AND table_name = '{tbl}' \
                 ORDER BY ordinal_position"
            ),
        );
        assert_eq!(sys_cols[0], vec![utf8("id"), utf8("BIGINT"), utf8("NO")]);
        assert_eq!(
            sys_cols[2],
            vec![utf8("amt"), utf8("DECIMAL(10,2)"), utf8("YES")]
        );

        let info_cols = query_rows(
            &mut ctx,
            &format!(
                "SELECT column_name, data_type, is_nullable FROM information_schema.columns \
                 WHERE table_catalog = 'lake' AND table_schema = 's' AND table_name = '{tbl}' \
                 ORDER BY ordinal_position"
            ),
        );
        assert_eq!(sys_cols, info_cols);

        // 2. INSERT INTO initially empty table with extreme boundary scalars (> 2^53, i64::MIN,
        //    u64::MAX, negative pre-1970 timestamp, empty & "null" strings, non-UTF8 binary,
        //    NULLs).
        ctx.execute_etl_sql(&format!(
            "INSERT INTO {qualified} VALUES \
             (9007199254740993, 18446744073709551615::UINT64, 12345.67, true, DATE '2024-02-29', TIMESTAMP '1969-12-31 23:59:59.123456Z', '', unhex('deadbeef80ff'), PARSE_JSON('{{\"k\":[1,true]}}')), \
             (-9223372036854775808, NULL, -99999999.99, false, NULL, NULL, 'null', unhex(''), NULL)"
        ))
        .unwrap();

        let rows = query_rows(
            &mut ctx,
            &format!("SELECT id, u64, amt, active, d, ts, note, raw FROM {qualified} ORDER BY id"),
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], ScalarValue::Int64(i64::MIN));
        assert_eq!(rows[0][1], ScalarValue::Null(DataType::UInt64));
        assert_eq!(rows[0][2], ScalarValue::Decimal128(-9_999_999_999, 10, 2));
        assert_eq!(rows[0][3], ScalarValue::Boolean(false));
        assert_eq!(rows[0][6], utf8("null"));
        assert_eq!(rows[0][7], ScalarValue::Binary(Vec::new()));

        assert_eq!(rows[1][0], ScalarValue::Int64(9_007_199_254_740_993));
        assert_eq!(rows[1][1], ScalarValue::UInt64(u64::MAX));
        assert_eq!(rows[1][2], ScalarValue::Decimal128(1_234_567, 10, 2));
        assert_eq!(rows[1][3], ScalarValue::Boolean(true));
        assert_eq!(rows[1][6], utf8(""));
        assert_eq!(
            rows[1][7],
            ScalarValue::Binary(vec![0xde, 0xad, 0xbe, 0xef, 0x80, 0xff])
        );

        // 3. NOT NULL constraint on INSERT is enforced without corrupting existing data.
        let null_err = ctx
            .execute_etl_sql(&format!(
                "INSERT INTO {qualified} VALUES (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
            ))
            .unwrap_err();
        assert!(
            matches!(
                null_err.code,
                ErrorCode::InvalidSql | ErrorCode::TypeMismatch
            ),
            "{null_err}"
        );
        assert_eq!(
            query_rows(&mut ctx, &format!("SELECT COUNT(*) FROM {qualified}"))[0][0],
            ScalarValue::Int64(2)
        );
    }

    // 4. 0-row CTAS and CREATE OR REPLACE TABLE update persisted schema cleanly.
    ctx.execute_etl_sql(
        "CREATE TABLE lake.s.empty_ctas USING csv AS \
         SELECT 1::BIGINT AS k, 9.95::DECIMAL(8, 2) AS price WHERE 1 = 0",
    )
    .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "DESCRIBE lake.s.empty_ctas")[1][1],
        utf8("DECIMAL(8,2)")
    );
    ctx.execute_etl_sql("INSERT INTO lake.s.empty_ctas VALUES (7, 42.50)")
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SELECT k, price FROM lake.s.empty_ctas"),
        vec![vec![
            ScalarValue::Int64(7),
            ScalarValue::Decimal128(4250, 8, 2)
        ]]
    );

    ctx.execute_etl_sql(
        "CREATE OR REPLACE TABLE lake.s.empty_ctas (code VARCHAR NOT NULL, flag BOOLEAN) USING jsonl",
    )
    .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "DESCRIBE lake.s.empty_ctas")[0],
        vec![
            utf8("code"),
            utf8("VARCHAR"),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(false),
        ]
    );

    // 5. External corruption of a NOT NULL column on disk fails closed with DataCorruption.
    let loaded = adapter
        .load_generic_table(&["s".into()], "empty_ctas")
        .unwrap()
        .unwrap();
    let data_dir = goose_io::local_path_from_location(&loaded.pointer.location).unwrap();
    std::fs::write(
        data_dir.join("part-00000-00000.jsonl"),
        b"{\"code\":null,\"flag\":true}\n",
    )
    .unwrap();
    ctx.clear_adhoc_sources();
    let corrupt_null_err = ctx
        .execute_etl_sql("SELECT code FROM lake.s.empty_ctas")
        .unwrap_err();
    assert_eq!(
        corrupt_null_err.code,
        ErrorCode::DataCorruption,
        "{corrupt_null_err}"
    );
    assert!(
        corrupt_null_err
            .message
            .contains("Null in non-nullable column 'code'"),
        "{corrupt_null_err}"
    );

    // 6. Corrupt pointer schema type on disk fails closed with DataCorruption, while legacy pointer
    //    without `"schema"` remains backward-compatible.
    let ptr_file = lake_dir.join("_catalog/tables/s/empty_ctas.json");
    let orig_ptr = std::fs::read_to_string(&ptr_file).unwrap();
    let bad_ptr = orig_ptr.replacen("\"VARCHAR\"", "\"NOT_A_TYPE\"", 1);
    assert_ne!(orig_ptr, bad_ptr);
    std::fs::write(&ptr_file, &bad_ptr).unwrap();
    ctx.clear_adhoc_sources();
    let bad_type_err = ctx
        .execute_etl_sql("SELECT * FROM lake.s.empty_ctas")
        .unwrap_err();
    assert_eq!(
        bad_type_err.code,
        ErrorCode::DataCorruption,
        "{bad_type_err}"
    );

    std::fs::write(
        data_dir.join("part-00000-00000.jsonl"),
        b"{\"code\":\"ok\",\"flag\":true}\n",
    )
    .unwrap();
    let legacy_ptr = format!(
        "{{\"format_version\":1,\"format\":\"jsonl\",\"table_uuid\":\"{}\",\"location\":\"{}\"}}",
        loaded.pointer.table_uuid, loaded.pointer.location
    );
    std::fs::write(&ptr_file, legacy_ptr).unwrap();
    ctx.clear_adhoc_sources();
    assert_eq!(
        query_rows(&mut ctx, "SELECT code, flag FROM lake.s.empty_ctas"),
        vec![vec![utf8("ok"), ScalarValue::Boolean(true)]]
    );

    // 7. Standalone bare-file schema-only USING jsonl|csv outside CAS catalog fails upfront with
    //    InvalidSql and leaves zero files on disk; Goose PARTITION BY message uses exact spelling.
    for fmt in ["jsonl", "csv"] {
        let bare = root.path().join(format!("bare_empty.{fmt}"));
        let err = ctx
            .execute_etl_sql(&format!(
                "CREATE TABLE bare_{fmt} (id BIGINT) USING {fmt} LOCATION '{}'",
                escaped_path(&bare)
            ))
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
        assert!(
            err.message.contains("cas") && err.message.contains("AS SELECT"),
            "{err}"
        );
        assert!(!bare.exists());
    }
    let goose_part_err = ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE gp (id BIGINT) USING goose PARTITION BY (id) LOCATION '{}'",
            escaped_path(&root.path().join("gp.goose"))
        ))
        .unwrap_err();
    assert_eq!(goose_part_err.code, ErrorCode::InvalidSql);
    assert!(
        goose_part_err
            .message
            .contains("PARTITION BY is unsupported for Goose tables"),
        "{goose_part_err}"
    );
}

#[test]
fn local_writes_into_read_only_mounted_catalogs_return_access_denied() {
    let root = tempfile::tempdir().unwrap();
    let cas_dir = root.path().join("ro_cas");
    let dir_cat = root.path().join("ro_dir");
    std::fs::create_dir_all(&cas_dir).unwrap();
    std::fs::create_dir_all(&dir_cat).unwrap();

    // Seed tables while writable.
    let mut seed = SessionContext::new();
    apply_toml(
        &mut seed,
        &format!(
            "[catalogs.ro_cas]\ntype = \"cas\"\nuri = \"{}\"\nread_only = false\n\
             [catalogs.ro_dir]\ntype = \"directory\"\nuri = \"{}\"\nread_only = false\n",
            escaped_path(&cas_dir),
            escaped_path(&dir_cat),
        ),
    );
    seed.execute_etl_sql("CREATE SCHEMA ro_cas.s").unwrap();
    seed.execute_etl_sql(
        "CREATE TABLE ro_cas.s.ice (id BIGINT) USING iceberg AS SELECT 1::BIGINT AS id",
    )
    .unwrap();
    seed.execute_etl_sql("CREATE TABLE ro_cas.s.js (id BIGINT) USING jsonl")
        .unwrap();
    seed.execute_etl_sql("CREATE VIEW ro_cas.s.v AS SELECT id FROM ro_cas.s.ice")
        .unwrap();
    seed.execute_etl_sql("CREATE TABLE ro_dir.items USING parquet AS SELECT 1::BIGINT AS id")
        .unwrap();

    // Re-mount both catalogs with `read_only = true`.
    let mut ctx = SessionContext::new();
    apply_toml(
        &mut ctx,
        &format!(
            "[catalogs.ro_cas]\ntype = \"cas\"\nuri = \"{}\"\nread_only = true\n\
             [catalogs.ro_dir]\ntype = \"directory\"\nuri = \"{}\"\nread_only = true\n",
            escaped_path(&cas_dir),
            escaped_path(&dir_cat),
        ),
    );

    let ext_pq = escaped_path(&dir_cat.join("items"));
    let denied_cases = [
        ("CREATE TABLE ro_cas.s.new_tbl (id BIGINT)", "ro_cas"),
        ("CREATE TABLE ro_cas.s.new_ctas AS SELECT 1 AS id", "ro_cas"),
        (
            "CREATE OR REPLACE TABLE ro_cas.s.ice AS SELECT 2::BIGINT AS id",
            "ro_cas",
        ),
        ("INSERT INTO ro_cas.s.ice VALUES (2)", "ro_cas"),
        ("INSERT INTO ro_cas.s.js VALUES (2)", "ro_cas"),
        (
            "INSERT OVERWRITE ro_cas.s.ice SELECT 2::BIGINT AS id",
            "ro_cas",
        ),
        ("DELETE FROM ro_cas.s.ice WHERE id = 1", "ro_cas"),
        ("UPDATE ro_cas.s.ice SET id = 9 WHERE id = 1", "ro_cas"),
        (
            "MERGE INTO ro_cas.s.ice t USING (SELECT 1::BIGINT AS id) s ON t.id = s.id \
             WHEN MATCHED THEN DELETE",
            "ro_cas",
        ),
        (
            "ALTER TABLE ro_cas.s.ice ADD COLUMN extra VARCHAR",
            "ro_cas",
        ),
        ("ALTER TABLE ro_cas.s.ice RENAME TO ro_cas.s.ice2", "ro_cas"),
        ("DROP TABLE ro_cas.s.ice", "ro_cas"),
        ("CREATE VIEW ro_cas.s.v2 AS SELECT 1 AS id", "ro_cas"),
        ("DROP VIEW ro_cas.s.v", "ro_cas"),
        ("CREATE SCHEMA ro_cas.s2", "ro_cas"),
        ("DROP SCHEMA ro_cas.s CASCADE", "ro_cas"),
        (
            "CREATE TABLE ro_dir.new_pq (id BIGINT) USING parquet",
            "ro_dir",
        ),
        ("INSERT INTO ro_dir.items VALUES (2)", "ro_dir"),
        ("DROP TABLE ro_dir.items PURGE", "ro_dir"),
    ];
    for (sql, catalog) in denied_cases {
        let err = ctx.execute_etl_sql(sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{sql}: {err}");
        assert!(
            err.message
                .contains(&format!("Cannot write into read-only catalog '{catalog}'")),
            "{sql}: {err}"
        );
    }
    let reg_err = ctx
        .execute_etl_sql(&format!(
            "REGISTER TABLE ro_cas.s.ext USING parquet LOCATION '{ext_pq}'"
        ))
        .unwrap_err();
    assert_eq!(reg_err.code, ErrorCode::AccessDenied, "{reg_err}");
    assert!(
        reg_err
            .message
            .contains("Cannot write into read-only catalog 'ro_cas'"),
        "{reg_err}"
    );

    // Unqualified writes after `USE ro_cas.s` also return AccessDenied, while TEMP tables stay
    // writable!
    ctx.execute_etl_sql("USE ro_cas.s").unwrap();
    for unqualified in [
        "INSERT INTO ice VALUES (3)",
        "CREATE TABLE fresh (id BIGINT)",
    ] {
        let err = ctx.execute_etl_sql(unqualified).unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{unqualified}: {err}");
        assert!(
            err.message
                .contains("Cannot write into read-only catalog 'ro_cas'"),
            "{unqualified}: {err}"
        );
    }
    ctx.execute_etl_sql("CREATE TEMP TABLE local_tmp (x BIGINT)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO local_tmp VALUES (42)")
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SELECT x FROM local_tmp"),
        vec![vec![ScalarValue::Int64(42)]]
    );
}

#[test]
fn summarize_formats_non_utf8_binary_bounds_cleanly() {
    let mut ctx = SessionContext::new();

    // 1. Single-row invalid UTF-8 payload.
    let single = query_rows(&mut ctx, "SUMMARIZE (SELECT unhex('deadbeef') AS payload)");
    assert_eq!(single.len(), 1);
    assert_eq!(single[0][0], utf8("payload"));
    assert_eq!(single[0][1], utf8("BINARY"));
    assert_eq!(single[0][2], utf8("\\xdeadbeef"));
    assert_eq!(single[0][3], utf8("\\xdeadbeef"));

    // 2. Multi-row with empty binary, invalid UTF-8 bytes, and NULLs.
    let multi = query_rows(
        &mut ctx,
        "SUMMARIZE (\
            SELECT unhex('') AS b \
            UNION ALL SELECT unhex('80ff00fe') \
            UNION ALL SELECT unhex('ffff') \
            UNION ALL SELECT CAST(NULL AS BINARY)\
        )",
    );
    assert_eq!(multi[0][2], utf8("\\x"));
    assert_eq!(multi[0][3], utf8("\\xffff"));
    assert_eq!(multi[0][10], ScalarValue::Int64(4));
    assert_eq!(multi[0][11], ScalarValue::Float64(25.0));

    // 3. All-NULL and empty BINARY inputs yield NULL min/max cleanly.
    for empty_or_null in [
        "SUMMARIZE (SELECT CAST(NULL AS BINARY) AS b)",
        "SUMMARIZE (SELECT unhex('ff') AS b WHERE 1 = 0)",
    ] {
        let rows = query_rows(&mut ctx, empty_or_null);
        assert_eq!(rows[0][2], ScalarValue::Null(DataType::Utf8));
        assert_eq!(rows[0][3], ScalarValue::Null(DataType::Utf8));
    }
}

#[test]
fn pg_compat_functions_and_pg_catalog_views_preserve_types_oids_and_security_invoker() {
    let root = tempfile::tempdir().unwrap();
    let lake_dir = root.path().join("lake");
    std::fs::create_dir_all(&lake_dir).unwrap();

    let mut ctx = SessionContext::new();

    // 1. Default session (`memory` / `default`) compatibility scalar probes (bare & pg_catalog.*).
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT current_database(), pg_catalog.current_database(), \
                    current_schema(), pg_catalog.current_schema(), \
                    current_schemas(true), current_schemas(false), current_schemas(NULL)"
        ),
        vec![vec![
            utf8("memory"),
            utf8("memory"),
            utf8("default"),
            utf8("default"),
            ScalarValue::Variant(
                goose_ir::variant::parse_json("[\"pg_catalog\",\"default\"]").unwrap()
            ),
            ScalarValue::Variant(goose_ir::variant::parse_json("[\"default\"]").unwrap()),
            ScalarValue::Null(DataType::Variant),
        ]]
    );

    // `pg_namespace` contains `default` and `pg_catalog` even before any tables exist.
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT nspname FROM pg_catalog.pg_namespace \
             WHERE nspname IN (current_schema(), 'pg_catalog') ORDER BY nspname"
        ),
        vec![vec![utf8("default")], vec![utf8("pg_catalog")]]
    );

    // 2. `current_setting` covers BI probes, live `system.settings`, missing_ok, NULL, dynamic
    //    columns, and failure modes.
    let settings_probe = query_rows(
        &mut ctx,
        "SELECT current_setting('server_version_num'), \
                pg_catalog.current_setting('DateStyle'), \
                current_setting('TIMEZONE'), \
                current_setting('client_encoding'), \
                current_setting('standard_conforming_strings'), \
                current_setting('integer_datetimes'), \
                current_setting('max_index_keys'), \
                current_setting('search_path'), \
                current_setting('max_recursion_depth'), \
                current_setting('unknown_guc_param', true), \
                current_setting(NULL), \
                current_setting('TimeZone', NULL)",
    );
    assert_eq!(
        settings_probe,
        vec![vec![
            utf8("150000"),
            utf8("ISO, MDY"),
            utf8("UTC"),
            utf8("UTF8"),
            utf8("on"),
            utf8("on"),
            utf8("32"),
            utf8("default"),
            utf8("10000"),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Null(DataType::Utf8),
        ]]
    );
    let ver = &query_rows(&mut ctx, "SELECT current_setting('server_version')")[0][0];
    assert!(matches!(ver, ScalarValue::Utf8(s) if s.starts_with("15.0 (GooseDB ")));

    ctx.execute_etl_sql("SET max_recursion_depth = 77").unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SELECT current_setting('max_recursion_depth')"),
        vec![vec![utf8("77")]]
    );

    // Dynamic column evaluation over `system.settings` and arbitrary `(key, missing_ok)` rows.
    let mismatch = query_rows(
        &mut ctx,
        "SELECT COUNT(*) FROM system.settings WHERE current_setting(name) <> value",
    );
    assert_eq!(mismatch, vec![vec![ScalarValue::Int64(0)]]);
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT current_setting(k, ok) FROM \
             (VALUES ('TimeZone', false), ('no_such_setting', true), (NULL, false), ('TimeZone', NULL)) t(k, ok)"
        ),
        vec![
            vec![utf8("UTC")],
            vec![ScalarValue::Null(DataType::Utf8)],
            vec![ScalarValue::Null(DataType::Utf8)],
            vec![ScalarValue::Null(DataType::Utf8)],
        ]
    );

    // Negative `current_setting` & `current_schemas` calls.
    for bad_fn_sql in [
        "SELECT current_setting('no_such_setting')",
        "SELECT current_setting('no_such_setting', false)",
        "SELECT current_setting(k, false) FROM (VALUES ('no_such_setting')) t(k)",
        "SELECT current_setting()",
        "SELECT current_setting('TimeZone', true, 'extra')",
        "SELECT current_setting(123)",
        "SELECT current_setting('TimeZone', 'not_bool')",
        "SELECT current_schemas()",
        "SELECT current_schemas(123)",
        "SELECT current_database('x')",
        "SELECT current_schema('x')",
    ] {
        assert!(
            ctx.execute_etl_sql(bad_fn_sql).is_err(),
            "expected error for `{bad_fn_sql}`"
        );
    }
    let dyn_err = ctx
        .execute_etl_sql("SELECT current_setting(k, false) FROM (VALUES ('no_such_setting')) t(k)")
        .unwrap_err();
    assert_eq!(dyn_err.code, ErrorCode::InvalidSql, "{dyn_err:?}");
    assert!(
        dyn_err
            .message
            .contains("Unrecognized configuration parameter 'no_such_setting'"),
        "{dyn_err:?}"
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT CASE WHEN false THEN current_setting('no_such_setting') ELSE 'ok' END"
        ),
        vec![vec![utf8("ok")]]
    );

    // All 4 functions appear in `system.functions`.
    let registered_compat = query_rows(
        &mut ctx,
        "SELECT function_name FROM system.functions \
         WHERE function_name IN ('current_database', 'current_schema', 'current_schemas', 'current_setting') \
         ORDER BY function_name",
    );
    assert_eq!(
        registered_compat,
        vec![
            vec![utf8("current_database")],
            vec![utf8("current_schema")],
            vec![utf8("current_schemas")],
            vec![utf8("current_setting")],
        ]
    );

    // 3. Workspace context switches (`[defaults].catalog` + `USE`) update `current_database()`,
    //    `current_schema()`, `current_schemas(...)`, and `current_setting('search_path')`, and
    //    multi-table `pg_catalog` BI reflection joins resolve exact types, OIDs, and nullability.
    apply_toml(
        &mut ctx,
        &format!(
            "[defaults]\ncatalog = \"lake.analytics\"\n\
             [catalogs.lake]\ntype = \"cas\"\nuri = \"{}\"\nread_only = false\n",
            escaped_path(&lake_dir)
        ),
    );
    ctx.execute_etl_sql("CREATE SCHEMA lake.analytics").unwrap();
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT current_database(), current_schema(), current_schemas(true), current_setting('search_path')"
        ),
        vec![vec![
            utf8("lake"),
            utf8("analytics"),
            ScalarValue::Variant(
                goose_ir::variant::parse_json("[\"pg_catalog\",\"analytics\"]").unwrap()
            ),
            utf8("analytics"),
        ]]
    );

    ctx.execute_etl_sql(
        "CREATE TABLE lake.analytics.orders (\
            order_id BIGINT NOT NULL, \
            total DECIMAL(10, 2) NOT NULL, \
            payload BINARY, \
            created_at TIMESTAMP\
        ) USING jsonl",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE lake.analytics.secret_salaries (emp VARCHAR, salary BIGINT) USING parquet",
    )
    .unwrap();

    // Create views with unique secret SQL markers so we can prove zero view-SQL leakage.
    for (vname, vsql) in [
        (
            "v_public",
            "SELECT order_id FROM lake.analytics.orders WHERE 'PUBLIC_VIEW_SQL_SECRET_111' <> ''",
        ),
        (
            "v_over_secret",
            "SELECT salary AS order_id FROM lake.analytics.secret_salaries WHERE 'OVER_SECRET_SQL_222' <> ''",
        ),
        (
            "v_direct_denied",
            "SELECT order_id FROM lake.analytics.orders WHERE 'DIRECT_DENIED_SQL_333' <> ''",
        ),
    ] {
        ctx.execute_etl_sql(&format!("CREATE VIEW lake.analytics.{vname} AS {vsql}"))
            .unwrap();
    }

    // Standard psql / pgjdbc / DBeaver / Metabase introspection query joining pg_class,
    // pg_namespace, pg_attribute, pg_type, pg_am, pg_index, pg_attrdef, pg_description.
    let bi_cols = query_rows(
        &mut ctx,
        "SELECT c.relname, c.relkind, a.attnum, a.attname, t.typname, a.attnotnull, a.atttypmod, \
                a.attisdropped, am.amname \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
         JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
         LEFT JOIN pg_catalog.pg_am am ON am.oid = c.relam \
         LEFT JOIN pg_catalog.pg_index idx ON idx.indrelid = c.oid \
         LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum \
         LEFT JOIN pg_catalog.pg_description d ON d.objoid = c.oid AND d.objsubid = a.attnum \
         WHERE n.nspname = current_schema() AND c.relname = 'orders' \
         ORDER BY a.attnum",
    );
    assert_eq!(
        bi_cols,
        vec![
            vec![
                utf8("orders"),
                utf8("r"),
                ScalarValue::Int16(1),
                utf8("order_id"),
                utf8("int8"),
                ScalarValue::Boolean(true),
                ScalarValue::Int32(-1),
                ScalarValue::Boolean(false),
                utf8("heap"),
            ],
            vec![
                utf8("orders"),
                utf8("r"),
                ScalarValue::Int16(2),
                utf8("total"),
                utf8("numeric"),
                ScalarValue::Boolean(true),
                ScalarValue::Int32(((10 << 16) | 2) + 4),
                ScalarValue::Boolean(false),
                utf8("heap"),
            ],
            vec![
                utf8("orders"),
                utf8("r"),
                ScalarValue::Int16(3),
                utf8("payload"),
                utf8("bytea"),
                ScalarValue::Boolean(false),
                ScalarValue::Int32(-1),
                ScalarValue::Boolean(false),
                utf8("heap"),
            ],
            vec![
                utf8("orders"),
                utf8("r"),
                ScalarValue::Int16(4),
                utf8("created_at"),
                utf8("timestamptz"),
                ScalarValue::Boolean(false),
                ScalarValue::Int32(-1),
                ScalarValue::Boolean(false),
                utf8("heap"),
            ],
        ]
    );

    // OIDs are positive and deterministic across repeated queries & session forks.
    let oids_1 = query_rows(
        &mut ctx,
        "SELECT oid, relname FROM pg_catalog.pg_class ORDER BY relname",
    );
    let mut forked = ctx.fork();
    let oids_2 = query_rows(
        &mut forked,
        "SELECT oid, relname FROM pg_catalog.pg_class ORDER BY relname",
    );
    assert_eq!(oids_1, oids_2);
    for row in &oids_1 {
        assert!(matches!(row[0], ScalarValue::Int32(id) if id >= 16_384));
    }
    // Every `typarray != 0` in `pg_type` resolves to an array entry in `pg_type`.
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT COUNT(*) FROM pg_catalog.pg_type t \
             LEFT JOIN pg_catalog.pg_type arr ON arr.oid = t.typarray \
             WHERE t.typarray <> 0 AND arr.oid IS NULL"
        ),
        vec![vec![ScalarValue::Int64(0)]]
    );
    assert!(!query_rows(&mut ctx, "DESCRIBE pg_catalog.pg_class").is_empty());
    assert!(query_rows(&mut ctx, "SELECT * FROM pg_catalog.pg_constraint").is_empty());

    // `prepare_remote_sql` never prepends `default_db` onto `pg_catalog.*`.
    let known: BTreeSet<String> = ["lake".to_owned()].into_iter().collect();
    let prepared = prepare_remote_sql(
        "SELECT relname FROM pg_catalog.pg_class WHERE relnamespace > 0",
        &RemoteRewriteContext {
            default_db: Some("lake.analytics"),
            known_catalogs: &known,
            session_tables: &BTreeSet::new(),
            remote_views: &BTreeMap::new(),
        },
    )
    .unwrap();
    assert_eq!(
        prepared.sql,
        "SELECT relname FROM pg_catalog.pg_class WHERE relnamespace > 0"
    );

    // 4. SECURITY INVOKER `catalog_filter` & ZERO view-definition SQL leakage across all
    //    `pg_catalog.*` views.
    let mut invoker = ctx.fork();
    invoker.set_catalog_filter(|name, _mount, _loc, _scan| {
        !name.ends_with("secret_salaries") && !name.ends_with("v_direct_denied")
    });
    invoker
        .execute_etl_sql("SET sandbox_read_only = true")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut invoker,
            "SELECT current_setting('transaction_read_only'), current_setting('sandbox_read_only')"
        ),
        vec![vec![utf8("on"), utf8("true")]]
    );

    let inv_classes = query_rows(
        &mut invoker,
        "SELECT relname, relkind FROM pg_catalog.pg_class ORDER BY relname",
    );
    assert!(inv_classes.contains(&vec![utf8("orders"), utf8("r")]));
    assert!(inv_classes.contains(&vec![utf8("v_public"), utf8("v")]));
    for hidden in ["secret_salaries", "v_over_secret", "v_direct_denied"] {
        assert!(
            !inv_classes.iter().any(|r| r[0] == utf8(hidden)),
            "denied relation '{hidden}' leaked into pg_class: {inv_classes:?}"
        );
    }
    let inv_attrs = query_rows(&mut invoker, "SELECT * FROM pg_catalog.pg_attribute");
    let inv_tables = query_rows(&mut invoker, "SELECT * FROM pg_catalog.pg_tables");
    let inv_views = query_rows(&mut invoker, "SELECT * FROM pg_catalog.pg_views");
    assert_eq!(
        inv_views,
        vec![vec![
            utf8("analytics"),
            utf8("v_public"),
            utf8("goose"),
            ScalarValue::Null(DataType::Utf8),
        ]]
    );
    for dump in [&inv_classes, &inv_attrs, &inv_tables, &inv_views] {
        for row in dump {
            for cell in row {
                if let ScalarValue::Utf8(s) = cell {
                    for marker in [
                        "PUBLIC_VIEW_SQL_SECRET_111",
                        "OVER_SECRET_SQL_222",
                        "DIRECT_DENIED_SQL_333",
                    ] {
                        assert!(!s.contains(marker), "leaked view SQL marker in '{s}'");
                    }
                }
            }
        }
    }

    // 5. Every write form targeting `pg_catalog.*` is rejected as read-only.
    for write_sql in [
        "INSERT INTO pg_catalog.pg_am VALUES (999, 'custom', 't')",
        "DELETE FROM pg_catalog.pg_class WHERE relname = 'orders'",
        "UPDATE pg_catalog.pg_type SET typname = 'hack' WHERE oid = 23",
        "CREATE TABLE pg_catalog.pg_class (id INT)",
        "CREATE TABLE pg_catalog.extra AS SELECT 1 AS id",
        "CREATE TEMP TABLE pg_catalog.temp_extra AS SELECT 1 AS id",
        "DROP TABLE pg_catalog.pg_class",
        "DROP TABLE IF EXISTS PG_CATALOG.PG_TYPE",
        "ALTER TABLE pg_catalog.pg_class ADD COLUMN extra VARCHAR",
        "CREATE VIEW pg_catalog.pg_views AS SELECT 1 AS id",
        "CREATE TEMP VIEW pg_catalog.pg_views AS SELECT 1 AS id",
        "DROP VIEW pg_catalog.pg_views",
        "DROP SCHEMA pg_catalog",
        r#"CREATE TABLE "PG_CATALOG".quoted_bypass (id INT)"#,
        r#"INSERT INTO "PG_CATALOG"."pg_am" VALUES (999, 'x', 't')"#,
    ] {
        let err: exn::Exn<DataFrameError> = ctx.execute_etl_sql(write_sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{write_sql}: {err}");
        assert!(
            err.message.contains("The pg_catalog schema is read-only"),
            "{write_sql}: {err}"
        );
    }
}

#[test]
fn quantified_array_comparisons_work_in_general_sql() {
    let mut ctx = SessionContext::new();

    // 1. Standard SQL quantified `= ANY(current_schemas(true))` over `pg_catalog.pg_namespace`.
    let ns_rows = query_rows(
        &mut ctx,
        "SELECT nspname FROM pg_catalog.pg_namespace \
         WHERE nspname = ANY(current_schemas(true)) \
         ORDER BY nspname",
    );
    assert_eq!(
        ns_rows,
        vec![vec![utf8("default")], vec![utf8("pg_catalog")]]
    );

    // 2. Full 3VL matrix for `ANY`, `SOME`, and `ALL` with empty arrays, NULL arrays, NULL
    //    elements, NULL LHS, and relational operators (`=`, `<>`, `<`, `<=`, `>`, `>=`).
    let matrix = query_rows(
        &mut ctx,
        "SELECT \
            1 = ANY(ARRAY[1, 2, 3]), \
            4 = SOME(ARRAY[1, 2, 3]), \
            1 = ANY(ARRAY[1, NULL]), \
            4 = ANY(ARRAY[1, NULL]), \
            NULL = ANY(ARRAY[]), \
            NULL = ALL(ARRAY[]), \
            1 = ANY(CAST(NULL AS VARIANT)), \
            NULL = ANY(ARRAY[1, 2]), \
            5 > ALL(ARRAY[1, 2, 3]), \
            2 > ALL(ARRAY[1, 2, 3]), \
            5 > ALL(ARRAY[1, NULL]), \
            1 > ALL(ARRAY[2, NULL]), \
            2 <> ALL(ARRAY[1, 3])",
    );
    assert_eq!(
        matrix,
        vec![vec![
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(true),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(true),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(false),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(true),
        ]]
    );

    // 3. Column-driven dynamic arrays and non-constant LHS.
    let col_rows = query_rows(
        &mut ctx,
        "SELECT id, x = ANY(arr), x < ALL(arr) FROM (\
            VALUES \
              (1, 2, ARRAY[1, 2, 3]), \
              (2, 0, ARRAY[1, 2]), \
              (3, NULL, ARRAY[]), \
              (4, 1, CAST(NULL AS VARIANT))\
         ) t(id, x, arr) ORDER BY id",
    );
    assert_eq!(
        col_rows,
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(false),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
            ],
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
            ],
            vec![
                ScalarValue::Int64(4),
                ScalarValue::Null(DataType::Boolean),
                ScalarValue::Null(DataType::Boolean),
            ],
        ]
    );

    // 4. Negative cases: non-array Variant and incompatible element types fail closed regardless of
    //    element order or typed-NULL LHS.
    for bad_sql in [
        "SELECT 1 = ANY(PARSE_JSON('42'))",
        "SELECT 1 = ANY(PARSE_JSON('{\"a\": 1}'))",
        "SELECT 1 = ANY(ARRAY['abc'])",
        "SELECT 1 = ANY(ARRAY[1, 'abc'])",
        "SELECT 1 = ANY(ARRAY['abc', 1])",
        "SELECT 1 = ALL(ARRAY[2, 'abc'])",
        "SELECT CAST(NULL AS BIGINT) = ANY(ARRAY['abc'])",
        "SELECT x = ANY(arr) FROM (VALUES (1, ARRAY[1, 'abc'])) t(x, arr)",
        "SELECT x = ANY(arr) FROM (VALUES (CAST(NULL AS BIGINT), ARRAY['abc'])) t(x, arr)",
        "SELECT 1 = ANY(123)",
    ] {
        assert!(
            ctx.execute_etl_sql(bad_sql).is_err(),
            "expected error for `{bad_sql}`"
        );
    }

    // 4b. Untyped NULL, empty-array 3VL, ISO date Utf8-vs-Date32 comparison, pipeline subquery
    //     suffixes, and parenthesized subquery expressions with postfix casts/subscripts inside
    //     `ANY(...)`.
    let edge_rows = query_rows(
        &mut ctx,
        "SELECT \
            NULL = ANY(ARRAY['abc']), \
            CAST(NULL AS BIGINT) = ANY(ARRAY[]), \
            CAST(NULL AS BIGINT) = ALL(ARRAY[]), \
            '2024-01-01' = ANY(ARRAY[DATE '2024-01-01']), \
            1 = ANY((SELECT ARRAY[1, 2])::VARIANT), \
            'default' = ANY((SELECT current_schemas(true))[1:2]), \
            1 = ANY((SELECT 1) UNION (SELECT 2)), \
            1 = ANY((SELECT 1 AS x) WHERE x = 1), \
            1 = ANY((SELECT 1) SAMPLE 100 PERCENT)",
    );
    assert_eq!(
        edge_rows,
        vec![vec![
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(true),
        ]]
    );
    // Constant-array and streaming-array quantified comparisons must raise the same parse error
    // regardless of element order instead of short-circuiting past an incompatible element.
    for bad_sql in [
        "SELECT 'bad' = ANY(ARRAY['bad', DATE '2024-01-01'])",
        "SELECT 'bad' = ANY(ARRAY[DATE '2024-01-01', 'bad'])",
        "SELECT s = ANY(ARRAY['bad', DATE '2024-01-01']) FROM (VALUES ('bad')) t(s)",
        "SELECT s = ANY(ARRAY[DATE '2024-01-01', 'bad']) FROM (VALUES ('bad')) t(s)",
    ] {
        assert!(
            ctx.execute_etl_sql(bad_sql).is_err(),
            "expected date parse error for {bad_sql}"
        );
    }

    // 5. `system.functions` exposes `array`.
    let fns = query_rows(
        &mut ctx,
        "SELECT function_name FROM system.functions WHERE function_name = 'array'",
    );
    assert_eq!(fns, vec![vec![utf8("array")]]);
}

#[test]
fn session_info_expressions_work_in_general_sql_and_views() {
    let mut ctx = SessionContext::new();

    // 1. General SQL session info expressions (including 2-part `pg_catalog.current_user` and view
    //    expansion) share the active session user SSOT.
    let info = query_rows(
        &mut ctx,
        "SELECT current_catalog, current_user, session_user, user, pg_catalog.current_user, \
                pg_catalog.current_catalog, pg_catalog.current_schema, \
                version() LIKE 'PostgreSQL % on goose' \
         FROM (VALUES (1)) t(x) \
         WHERE current_catalog = current_database() \
           AND current_user = session_user \
           AND pg_catalog.version() = version()",
    );
    assert_eq!(
        info,
        vec![vec![
            utf8("memory"),
            utf8("goose"),
            utf8("goose"),
            utf8("goose"),
            utf8("goose"),
            utf8("memory"),
            utf8("default"),
            ScalarValue::Boolean(true),
        ]]
    );

    // Quoted identifiers and shadowed `pg_catalog` table aliases (including outer correlated
    // scopes) must not fold to session literals.
    for bad_sql in [
        "SELECT pg_catalog.\"CURRENT_USER\"",
        "SELECT pg_catalog.user FROM (SELECT 1 AS id) AS pg_catalog",
    ] {
        assert!(
            ctx.execute_etl_sql(bad_sql).is_err(),
            "expected column-not-found for `{bad_sql}`"
        );
    }
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT (SELECT pg_catalog.user) FROM (VALUES ('alice')) AS pg_catalog(\"user\")",
        ),
        vec![vec![utf8("alice")]]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT DISTINCT ON (pg_catalog.user) id \
             FROM (VALUES (1, 'b'), (2, 'a')) AS pg_catalog(id, \"user\") \
             ORDER BY pg_catalog.user, id",
        ),
        vec![vec![ScalarValue::Int64(2)], vec![ScalarValue::Int64(1)],]
    );

    ctx.set_current_user(Some("ada".to_owned()));
    ctx.execute_etl_sql(
        "CREATE TEMP VIEW whoami_v AS SELECT current_user AS u, pg_catalog.current_user AS pgu",
    )
    .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SELECT u, pgu FROM whoami_v"),
        vec![vec![utf8("ada"), utf8("ada")]]
    );
    // Workspace views using session-dependent functions must rebind per session user, and
    // `apply_workspace` must preserve an explicitly configured session user.
    let ws = goose_lakehouse::workspace::WorkspaceSpec::parse(
        "[views.ws_whoami]\nsql = \"SELECT current_user AS u, pg_catalog.current_user AS pgu\"\n",
    )
    .unwrap();
    ctx.apply_workspace(&ws, goose_lakehouse::workspace::TrustPosture::TrustedHost)
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SELECT u, pgu FROM ws_whoami"),
        vec![vec![utf8("ada"), utf8("ada")]]
    );
    ctx.set_current_user(Some("bob".to_owned()));
    assert_eq!(
        query_rows(&mut ctx, "SELECT u, pgu FROM ws_whoami"),
        vec![vec![utf8("bob"), utf8("bob")]]
    );
    ctx.set_current_user(None);
    ctx.apply_workspace(&ws, goose_lakehouse::workspace::TrustPosture::TrustedHost)
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SELECT u, pgu FROM ws_whoami"),
        vec![vec![utf8("goose"), utf8("goose")]]
    );

    // 2. `system.functions` exposes all session info functions.
    let fns = query_rows(
        &mut ctx,
        "SELECT function_name FROM system.functions \
         WHERE function_name IN ('current_catalog', 'current_user', 'session_user', 'user', 'version') \
         ORDER BY function_name",
    );
    assert_eq!(
        fns,
        vec![
            vec![utf8("current_catalog")],
            vec![utf8("current_user")],
            vec![utf8("session_user")],
            vec![utf8("user")],
            vec![utf8("version")],
        ]
    );
}
