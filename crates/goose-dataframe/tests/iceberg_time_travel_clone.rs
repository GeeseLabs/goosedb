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

//! End-to-end SQL tests for Iceberg `AT (VERSION | TIMESTAMP | BRANCH | TAG => ...)`
//! time travel and zero-copy `CREATE [OR REPLACE] TABLE dst CLONE src [AT (...)]`.

use std::path::Path;

use goose_io::LocationPolicy;
use goose_io::credentials::StorageCredentials;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_lakehouse::IcebergTableMetadata;
use goose_session::SessionContext;
use goose_session::SqlOutput;

fn table_root() -> tempfile::TempDir {
    // Confined roots are compared with resolved paths. On macOS, /var aliases /private/var.
    tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
}

fn collect_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected rows from {sql}");
    };
    let mut rows = Vec::new();
    for batch in batches {
        let b = batch.compact();
        for r in 0..b.num_rows {
            rows.push(
                (0..b.columns.len())
                    .map(|c| b.columns[c].get_scalar(r))
                    .collect(),
            );
        }
    }
    rows
}

fn count_files(dir: &Path) -> usize {
    if !dir.exists() {
        return 0;
    }
    let mut n = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let p = entry.unwrap().path();
        if p.is_dir() {
            n += count_files(&p);
        } else {
            n += 1;
        }
    }
    n
}

fn attach_refs_and_separate_timestamps(
    table_dir: &Path,
    snap1: i64,
    snap2: i64,
    ts1: i64,
    ts2: i64,
) {
    let hint_path = table_dir.join("metadata").join("version-hint.text");
    let ver: u64 = std::fs::read_to_string(&hint_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let meta_path = table_dir
        .join("metadata")
        .join(format!("v{ver}.metadata.json"));
    let mut raw = std::fs::read_to_string(&meta_path).unwrap();
    let extra = format!(
        r#""dev": {{"snapshot-id": {snap1}, "type": "branch"}}, "v1_tag": {{"snapshot-id": {snap1}, "type": "tag"}}, "main":"#
    );
    assert!(raw.contains("\"main\":"), "expected main ref in metadata");
    raw = raw.replacen("\"main\":", &extra, 1);
    if ts2 <= ts1 {
        let needle = format!("\"snapshot-id\": {snap2}");
        if let Some(pos) = raw.find(&needle) {
            let ts_needle = format!("\"timestamp-ms\": {ts2}");
            if let Some(rel) = raw[pos..].find(&ts_needle) {
                let start = pos + rel;
                let end = start + ts_needle.len();
                let bumped = format!("\"timestamp-ms\": {}", ts1 + 60_000);
                raw.replace_range(start..end, &bumped);
            }
        }
    }
    std::fs::write(&meta_path, raw).unwrap();
}

#[test]
fn sql_time_travel_at_syntax_branch_tag_and_zero_copy_clone() {
    let tmp = table_root();
    let src_dir = tmp.path().join("src_tbl");
    let clone_cur_dir = tmp.path().join("clone_cur");
    let clone_branch_dir = tmp.path().join("clone_branch");
    let clone_tag_dir = tmp.path().join("clone_tag");

    let mut ctx = SessionContext::new();
    ctx.set_location_policy(LocationPolicy::confined(vec![tmp.path().to_path_buf()]));

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE src (id BIGINT NOT NULL, region VARCHAR NOT NULL, val BIGINT NOT NULL) \
         PARTITION BY (region) LOCATION '{}'",
        src_dir.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO src VALUES (1, 'us', 10), (2, 'eu', 20)")
        .unwrap();
    let meta1 = IcebergTableMetadata::load_from_table_dir(&src_dir).unwrap();
    let snap1 = meta1.current_snapshot_id.unwrap();
    let ts1 = meta1
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == snap1)
        .unwrap()
        .timestamp_ms;

    ctx.execute_etl_sql("INSERT INTO src VALUES (3, 'us', 30)")
        .unwrap();
    let meta2 = IcebergTableMetadata::load_from_table_dir(&src_dir).unwrap();
    let snap2 = meta2.current_snapshot_id.unwrap();
    let ts2 = meta2
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == snap2)
        .unwrap()
        .timestamp_ms;

    // Attach named branch `dev` -> snap1 and tag `v1_tag` -> snap1 (and ensure deterministic
    // timestamp separation without wall-clock sleep), then re-open via table refresh.
    attach_refs_and_separate_timestamps(&src_dir, snap1, snap2, ts1, ts2);
    let creds = StorageCredentials::default()
        .with_location_policy(LocationPolicy::confined(vec![tmp.path().to_path_buf()]));
    ctx.register_iceberg_location("src", &src_dir.to_string_lossy(), None, creds)
        .unwrap();

    // 1. Implicit alias `at` remains valid (AT only starts time travel when followed by `(`).
    assert_eq!(
        collect_rows(&mut ctx, "SELECT at.id FROM src at ORDER BY at.id"),
        vec![
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(3)],
        ]
    );

    // 2. AT (VERSION => ...), AT (TIMESTAMP => ...), AT (BRANCH => ...), AT (TAG => ...).
    assert_eq!(
        collect_rows(
            &mut ctx,
            &format!("SELECT id, val FROM src AT (VERSION => {snap1}) ORDER BY id")
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );
    assert_eq!(
        collect_rows(
            &mut ctx,
            &format!(
                "SELECT id, val FROM src AT (TIMESTAMP => TIMESTAMP '1970-01-01 00:00:00' + INTERVAL '{ts1}' MILLISECOND) ORDER BY id"
            )
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );
    assert_eq!(
        collect_rows(
            &mut ctx,
            "SELECT id, val FROM src AT (BRANCH => 'dev') ORDER BY id"
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );
    assert_eq!(
        collect_rows(
            &mut ctx,
            "SELECT id, val FROM src AT (TAG => 'v1_tag') ORDER BY id"
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );
    assert_eq!(
        collect_rows(
            &mut ctx,
            &format!(
                "SELECT id FROM read_iceberg('{}') AT (BRANCH => 'dev') ORDER BY id",
                src_dir.display()
            )
        ),
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]]
    );
    assert_eq!(
        collect_rows(
            &mut ctx,
            &format!(
                "SELECT id FROM read_iceberg('{}', branch => 'dev') ORDER BY id",
                src_dir.display()
            )
        ),
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]]
    );
    assert_eq!(
        collect_rows(
            &mut ctx,
            &format!(
                "SELECT id FROM read_iceberg('{}', tag => 'v1_tag') ORDER BY id",
                src_dir.display()
            )
        ),
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]]
    );

    // 3. Zero-copy CREATE TABLE dst CLONE src [AT (...)].
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE dst_cur CLONE src LOCATION '{}'",
        clone_cur_dir.display()
    ))
    .unwrap();
    assert_eq!(
        count_files(&clone_cur_dir.join("data")),
        0,
        "zero-copy CLONE must not copy Parquet data files"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM dst_cur ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
            vec![ScalarValue::Int64(3), ScalarValue::Int64(30)],
        ]
    );

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE dst_branch CLONE src AT (BRANCH => 'dev') LOCATION '{}'",
        clone_branch_dir.display()
    ))
    .unwrap();
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM dst_branch ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE dst_tag CLONE src AT (TAG => 'v1_tag') LOCATION '{}'",
        clone_tag_dir.display()
    ))
    .unwrap();
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id FROM dst_tag ORDER BY id"),
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]]
    );

    // 4. Independent mutation isolation: mutating dst_cur does not affect src.
    ctx.execute_etl_sql("INSERT INTO dst_cur VALUES (4, 'ap', 40)")
        .unwrap();
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id FROM dst_cur ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(3)],
            vec![ScalarValue::Int64(4)],
        ]
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id FROM src ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(3)],
        ]
    );

    // 5. IF NOT EXISTS skips cleanly; duplicate without OR REPLACE fails; OR REPLACE updates clone.
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE IF NOT EXISTS dst_branch CLONE src AT (VERSION => {snap2}) LOCATION '{}'",
        clone_branch_dir.display()
    ))
    .unwrap();
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id FROM dst_branch ORDER BY id"),
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]]
    );
    assert_eq!(
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE dst_branch CLONE src AT (VERSION => {snap2}) LOCATION '{}'",
            clone_branch_dir.display()
        ))
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
    ctx.execute_etl_sql(&format!(
        "CREATE OR REPLACE TABLE dst_branch CLONE src AT (VERSION => {snap2}) LOCATION '{}'",
        clone_branch_dir.display()
    ))
    .unwrap();
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id FROM dst_branch ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(3)],
        ]
    );
}

#[test]
fn sql_clone_and_time_travel_reject_invalid_forms_and_guardrails() {
    let tmp = table_root();
    let src_dir = tmp.path().join("src_tbl");
    let dst_dir = tmp.path().join("dst_tbl");

    let mut ctx = SessionContext::new();
    ctx.set_location_policy(LocationPolicy::confined(vec![tmp.path().to_path_buf()]));
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE src (id BIGINT NOT NULL) LOCATION '{}'",
        src_dir.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO src VALUES (1)").unwrap();

    // Non-Iceberg temp table must be rejected as CLONE source.
    ctx.execute_etl_sql("CREATE TEMP TABLE mem_tbl AS SELECT 1 AS id")
        .unwrap();

    let bad_clone_err = ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE bad_dst CLONE mem_tbl LOCATION '{}'",
            dst_dir.display()
        ))
        .unwrap_err();
    assert_eq!(bad_clone_err.code, ErrorCode::InvalidSql);
    assert_eq!(
        bad_clone_err.message,
        "Table 'mem_tbl' (format 'memory') does not support CLONE"
    );
    assert_eq!(
        ctx.execute_etl_sql("CREATE TEMP TABLE tmp_clone CLONE src")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        ctx.execute_etl_sql(&format!(
            "EXPLAIN CREATE TABLE bad_dst CLONE src LOCATION '{}'",
            dst_dir.display()
        ))
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        ctx.execute_etl_sql("SELECT * FROM src AT (BRANCH => '')")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        ctx.execute_etl_sql("SELECT * FROM src AT (BRANCH => 'no_such_branch')")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        ctx.execute_etl_sql(&format!(
            "CREATE OR REPLACE TABLE src CLONE src LOCATION '{}'",
            src_dir.display()
        ))
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
    // Column-alias list with table alias named `at` must parse cleanly (no premature AT cut).
    assert_eq!(
        collect_rows(&mut ctx, "SELECT at.x FROM src at(x)"),
        vec![vec![ScalarValue::Int64(1)]]
    );
    // CREATE OR REPLACE TABLE <non-Iceberg temp table> CLONE must reject instead of writing
    // memory:/.
    assert_eq!(
        ctx.execute_etl_sql("CREATE OR REPLACE TABLE mem_tbl CLONE src")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    // Persistent target validation rejects .goose file destinations for Iceberg CLONE.
    assert_eq!(
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE bad_goose CLONE src LOCATION '{}'",
            tmp.path().join("bad.goose").display()
        ))
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
    // Unsupported WITH options are rejected on CLONE instead of silently ignored.
    assert_eq!(
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE bad_opt CLONE src LOCATION '{}' WITH (format_version = 2)",
            dst_dir.display()
        ))
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
    // IF NOT EXISTS against an existing unregistered on-disk Iceberg table registers without error.
    let existing_dir = tmp.path().join("preexisting_disk");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE seed_disk CLONE src LOCATION '{}'",
        existing_dir.display()
    ))
    .unwrap();
    let msg = collect_rows(
        &mut ctx,
        &format!(
            "CREATE TABLE IF NOT EXISTS disk_existing CLONE src LOCATION '{}'",
            existing_dir.display()
        ),
    );
    assert!(
        matches!(&msg[0][0], ScalarValue::Utf8(s) if s.contains("already exists")),
        "{msg:?}"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id FROM disk_existing"),
        vec![vec![ScalarValue::Int64(1)]]
    );

    // Pinned Iceberg source must clone the pinned snapshot rather than latest unpinned head.
    let snap1 = IcebergTableMetadata::load_from_table_dir(&src_dir)
        .unwrap()
        .current_snapshot_id
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO src VALUES (2)").unwrap();
    let pinned_src = goose_lakehouse::iceberg::IcebergTableSource::open_location(
        "src_pinned",
        &src_dir.to_string_lossy(),
        Some(snap1),
        goose_io::credentials::StorageCredentials::default(),
    )
    .unwrap();
    ctx.register_table("src_pinned", std::sync::Arc::new(pinned_src));
    let pinned_clone_dir = tmp.path().join("pinned_clone");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE dst_pinned CLONE src_pinned LOCATION '{}'",
        pinned_clone_dir.display()
    ))
    .unwrap();
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id FROM dst_pinned ORDER BY id"),
        vec![vec![ScalarValue::Int64(1)]]
    );

    ctx.set_read_only(true);
    assert_eq!(
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE ro_dst CLONE src LOCATION '{}'",
            dst_dir.display()
        ))
        .unwrap_err()
        .code,
        ErrorCode::AccessDenied
    );

    // P0-2: catalog_filter blocks CLONE over registered source even via memory.default.<name>.
    let mut filtered = SessionContext::new();
    filtered.set_location_policy(LocationPolicy::confined(vec![tmp.path().to_path_buf()]));
    filtered
        .execute_etl_sql(&format!(
            "CREATE TABLE secret_tbl (id BIGINT NOT NULL) LOCATION '{}'",
            tmp.path().join("secret_tbl").display()
        ))
        .unwrap();
    filtered
        .execute_etl_sql("INSERT INTO secret_tbl VALUES (42)")
        .unwrap();
    filtered.set_catalog_filter(|name, _alias, _path, _scan| name != "secret_tbl");
    assert_eq!(
        filtered
            .execute_etl_sql(&format!(
                "CREATE TABLE exfil_mem CLONE memory.default.secret_tbl LOCATION '{}'",
                tmp.path().join("exfil_mem").display()
            ))
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // P0-1: directory-mount decoy metadata pointing to a denied nested subdir is rejected.
    let mount_root = tmp.path().join("finance");
    let secret_dir = mount_root.join("audits").join("secret");
    let decoy_dir = mount_root.join("public").join("decoy");
    let mut setup = SessionContext::new();
    setup.set_location_policy(LocationPolicy::confined(vec![tmp.path().to_path_buf()]));
    setup
        .execute_etl_sql(&format!(
            "CREATE TABLE aud_secret (id BIGINT NOT NULL) LOCATION '{}'",
            secret_dir.display()
        ))
        .unwrap();
    setup
        .execute_etl_sql("INSERT INTO aud_secret VALUES (99)")
        .unwrap();
    let decoy_meta_dir = decoy_dir.join("metadata");
    std::fs::create_dir_all(&decoy_meta_dir).unwrap();
    let secret_meta = secret_dir.join("metadata").join("v2.metadata.json");
    let decoy_meta = decoy_meta_dir.join("v1.metadata.json");
    std::fs::copy(&secret_meta, &decoy_meta).unwrap();

    let mut dir_ctx = SessionContext::new();
    dir_ctx.set_location_policy(LocationPolicy::confined(vec![tmp.path().to_path_buf()]));
    let mount_ws = goose_lakehouse::workspace::parse_str(
        &format!(
            "version = 1\n[catalogs.finance]\ntype = \"directory\"\nuri = '{}'\nread_only = false\n",
            mount_root.display()
        ),
        goose_lakehouse::workspace::WorkspaceFormat::Toml,
    )
    .unwrap();
    dir_ctx
        .apply_workspace(
            &mount_ws,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    dir_ctx.set_catalog_filter(|_name, _alias, path, _scan| {
        !path.is_some_and(|p| p.contains("/audits/"))
    });
    assert_eq!(
        dir_ctx
            .execute_etl_sql(&format!(
                "CREATE TABLE exfil_dir CLONE finance.public.decoy LOCATION '{}'",
                tmp.path().join("exfil_dir").display()
            ))
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
}

#[test]
fn clone_keeps_rows_and_lineage_after_source_gc() {
    let tmp = table_root();
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE src (id BIGINT NOT NULL) USING ICEBERG LOCATION '{}'",
        src.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO src SELECT range FROM range(10)")
        .unwrap();
    ctx.execute_etl_sql("DELETE FROM src WHERE id = 1").unwrap();
    assert_eq!(count_files(&src.join("data")), 2); // Parquet and Puffin
    let clone_status = collect_rows(
        &mut ctx,
        &format!("CREATE TABLE dst CLONE src LOCATION '{}'", dst.display()),
    );
    assert_eq!(
        clone_status,
        vec![vec![ScalarValue::Utf8(
            "Cloned table 'dst' from 'src' (9 rows)".into()
        )]],
        "CLONE receipt must report logical live rows after Puffin DV deletes"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT COUNT(*) FROM dst"),
        vec![vec![ScalarValue::Int64(9)]]
    );
    let read_clone = || {
        let mut reader = SessionContext::new();
        let table = goose_lakehouse::IcebergTableSource::open_location(
            "dst",
            &dst.to_string_lossy(),
            None,
            StorageCredentials::default(),
        )
        .unwrap()
        .with_row_locator_and_lineage_columns("__file", "__pos", "_row_id")
        .unwrap();
        reader.register_table("dst", std::sync::Arc::new(table));
        collect_rows(&mut reader, "SELECT id, _row_id FROM dst ORDER BY id")
    };
    let before = read_clone();
    assert_eq!(before.len(), 9);
    assert!(
        before
            .iter()
            .all(|row| matches!(row[1], ScalarValue::Int64(_)))
    );

    ctx.execute_etl_sql("UPDATE src SET id = 12 WHERE id = 2")
        .unwrap();
    ctx.execute_etl_sql("OPTIMIZE src WITH (DATA, FORCE)")
        .unwrap();
    // Only an explicit override permits a zero orphan retention interval.
    ctx.set_write_origin(goose_ir::WriteOriginWire::Override);
    ctx.execute_etl_sql(
        "OPTIMIZE src WITH (expire_snapshots = true, retain_last = 1, \
         older_than = '0s', remove_orphans = true)",
    )
    .unwrap();
    assert_eq!(read_clone(), before);
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id FROM dst ORDER BY id"),
        (0..10)
            .filter(|&i| i != 1)
            .map(|i| vec![ScalarValue::Int64(i)])
            .collect::<Vec<_>>()
    );
}

#[test]
fn clone_retention_matches_reference_oracle_across_random_gc() {
    use std::collections::BTreeMap;

    let tmp = table_root();
    let src = tmp.path().join("src");
    let c1 = tmp.path().join("c1");
    let c2 = tmp.path().join("c2");
    let mut ctx = SessionContext::new();
    ctx.set_write_origin(goose_ir::WriteOriginWire::Override);
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE src (id BIGINT NOT NULL, v BIGINT NOT NULL) USING ICEBERG LOCATION '{}'",
        src.display()
    ))
    .unwrap();

    let mut oracle_src: BTreeMap<i64, i64> = BTreeMap::new();
    let mut oracle_c1: Option<BTreeMap<i64, i64>> = None;
    let mut oracle_c2: Option<BTreeMap<i64, i64>> = None;
    let mut snapshots: Vec<(i64, BTreeMap<i64, i64>)> = Vec::new();
    let mut next_id = 1i64;
    let mut rng = 0x30a5_cafe_1234_5678u64;
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let snapshot_id = |dir: &std::path::Path| {
        goose_lakehouse::IcebergTableMetadata::load_from_table_dir(dir)
            .unwrap()
            .current_snapshot_id
    };
    let read_map = |ctx: &mut SessionContext, tbl: &str| -> BTreeMap<i64, i64> {
        collect_rows(ctx, &format!("SELECT id, v FROM {tbl} ORDER BY id"))
            .into_iter()
            .map(|r| match (&r[0], &r[1]) {
                (ScalarValue::Int64(id), ScalarValue::Int64(v)) => (*id, *v),
                other => panic!("unexpected row {other:?}"),
            })
            .collect()
    };

    for step in 0..24 {
        let op = if step < 2 { 0 } else { next_u64() % 6 };
        match op {
            0 => {
                let a = next_id;
                let b = next_id + 1;
                next_id += 2;
                let va = (step as i64) * 10 + 1;
                let vb = (step as i64) * 10 + 2;
                ctx.execute_etl_sql(&format!("INSERT INTO src VALUES ({a}, {va}), ({b}, {vb})"))
                    .unwrap();
                oracle_src.insert(a, va);
                oracle_src.insert(b, vb);
                if let Some(sid) = snapshot_id(&src) {
                    snapshots.push((sid, oracle_src.clone()));
                }
            }
            1 if !oracle_src.is_empty() => {
                let keys: Vec<i64> = oracle_src.keys().copied().collect();
                let victim = keys[(next_u64() as usize) % keys.len()];
                ctx.execute_etl_sql(&format!("DELETE FROM src WHERE id = {victim}"))
                    .unwrap();
                oracle_src.remove(&victim);
                if let Some(sid) = snapshot_id(&src) {
                    snapshots.push((sid, oracle_src.clone()));
                }
            }
            2 if !oracle_src.is_empty() => {
                let keys: Vec<i64> = oracle_src.keys().copied().collect();
                let target = keys[(next_u64() as usize) % keys.len()];
                let new_v = 1000 + step as i64;
                ctx.execute_etl_sql(&format!("UPDATE src SET v = {new_v} WHERE id = {target}"))
                    .unwrap();
                oracle_src.insert(target, new_v);
                if let Some(sid) = snapshot_id(&src) {
                    snapshots.push((sid, oracle_src.clone()));
                }
            }
            3 | 4 => {
                let (name, dir, slot) = if op == 3 {
                    ("c1", &c1, &mut oracle_c1)
                } else {
                    ("c2", &c2, &mut oracle_c2)
                };
                let replace = if slot.is_some() { "OR REPLACE " } else { "" };
                let use_hist = !snapshots.is_empty() && next_u64() % 2 == 0;
                if use_hist {
                    // Only pick snapshots still live in src metadata.
                    let meta =
                        goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&src).unwrap();
                    let live: Vec<_> = snapshots
                        .iter()
                        .filter(|(sid, _)| meta.snapshots.iter().any(|s| s.snapshot_id == *sid))
                        .collect();
                    if let Some((sid, expected)) = live.get((next_u64() as usize) % live.len()) {
                        ctx.execute_etl_sql(&format!(
                            "CREATE {replace}TABLE {name} CLONE src AT (VERSION => {sid}) LOCATION '{}'",
                            dir.display()
                        ))
                        .unwrap();
                        *slot = Some(expected.clone());
                    }
                } else {
                    ctx.execute_etl_sql(&format!(
                        "CREATE {replace}TABLE {name} CLONE src LOCATION '{}'",
                        dir.display()
                    ))
                    .unwrap();
                    *slot = Some(oracle_src.clone());
                }
            }
            _ => {
                ctx.execute_etl_sql("OPTIMIZE src WITH (DATA, FORCE)")
                    .unwrap();
                ctx.execute_etl_sql(
                    "OPTIMIZE src WITH (expire_snapshots = true, retain_last = 1, \
                     older_than = '0s', remove_orphans = true)",
                )
                .unwrap();
            }
        }
        assert_eq!(
            read_map(&mut ctx, "src"),
            oracle_src,
            "src mismatch at step {step}"
        );
        if let Some(ref exp) = oracle_c1 {
            assert_eq!(&read_map(&mut ctx, "c1"), exp, "c1 mismatch at step {step}");
        }
        if let Some(ref exp) = oracle_c2 {
            assert_eq!(&read_map(&mut ctx, "c2"), exp, "c2 mismatch at step {step}");
        }
    }
}

#[test]
fn clone_receipt_live_rows_match_count_star_with_deletes_and_updates() {
    let tmp = table_root();
    for (fmt_ver, suffix) in [(2, "v2"), (3, "v3")] {
        let src = tmp.path().join(format!("src_{suffix}"));
        let dst = tmp.path().join(format!("dst_{suffix}"));
        let empty_dst = tmp.path().join(format!("empty_dst_{suffix}"));
        let mut ctx = SessionContext::new();
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE src_{suffix} (id BIGINT NOT NULL, val BIGINT NOT NULL) \
             USING iceberg LOCATION '{}' WITH (format_version = {fmt_ver})",
            src.display()
        ))
        .unwrap();
        ctx.execute_etl_sql(&format!(
            "INSERT INTO src_{suffix} SELECT range, range * 10 FROM range(10)"
        ))
        .unwrap();
        ctx.execute_etl_sql(&format!("DELETE FROM src_{suffix} WHERE id IN (1, 4, 7)"))
            .unwrap();
        ctx.execute_etl_sql(&format!("UPDATE src_{suffix} SET val = 999 WHERE id = 2"))
            .unwrap();

        let status = collect_rows(
            &mut ctx,
            &format!(
                "CREATE TABLE dst_{suffix} CLONE src_{suffix} LOCATION '{}'",
                dst.display()
            ),
        );
        let expected_count =
            match &collect_rows(&mut ctx, &format!("SELECT COUNT(*) FROM dst_{suffix}"))[0][0] {
                ScalarValue::Int64(n) => *n,
                other => panic!("expected Int64 count, got {other:?}"),
            };
        assert_eq!(expected_count, 7);
        assert_eq!(
            status,
            vec![vec![ScalarValue::Utf8(format!(
                "Cloned table 'dst_{suffix}' from 'src_{suffix}' ({expected_count} rows)"
            ))]]
        );

        // Deleting all remaining rows reports 0 live rows cleanly without underflow.
        ctx.execute_etl_sql(&format!("DELETE FROM src_{suffix}"))
            .unwrap();
        let zero_status = collect_rows(
            &mut ctx,
            &format!(
                "CREATE TABLE empty_dst_{suffix} CLONE src_{suffix} LOCATION '{}'",
                empty_dst.display()
            ),
        );
        assert_eq!(
            collect_rows(
                &mut ctx,
                &format!("SELECT COUNT(*) FROM empty_dst_{suffix}")
            ),
            vec![vec![ScalarValue::Int64(0)]]
        );
        assert_eq!(
            zero_status,
            vec![vec![ScalarValue::Utf8(format!(
                "Cloned table 'empty_dst_{suffix}' from 'src_{suffix}' (0 rows)"
            ))]]
        );
    }
}
