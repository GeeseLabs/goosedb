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

//! Flat composable Iceberg v3 lifecycle differential driver against a naive
//! `BTreeMap` reference set (`id -> (part, val, immutable_row_id)` + snapshot history).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use goose_exec::ExecutionConfig;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue::Int64;
use goose_ir::ScalarValue::Null;
use goose_ir::ScalarValue::Utf8;
use goose_ir::WriteOriginWire;
use goose_lakehouse::iceberg;
use goose_lakehouse::iceberg::DmlConflictPolicy;
use goose_lakehouse::iceberg::IcebergDmlRequest;
use goose_lakehouse::iceberg::IcebergSnapshotSelector as At;
use goose_lakehouse::iceberg::IcebergTableMetadata;
use goose_lakehouse::iceberg::IcebergTableSource;
use goose_lakehouse::iceberg::commit_iceberg_dml_location;
use goose_lakehouse::iceberg::compact::CompactionRun;
use goose_lakehouse::test_utils::iceberg::writer::load_existing_metadata_version;
use goose_lakehouse::test_utils::iceberg::writer::write_metadata_and_hint;
use goose_session::SessionContext;
use goose_vector::ScanPlanRequest;
use goose_vector::TableSource;

// Naive reference truth (<= 20 lines): id -> (part, val, immutable _row_id), snapshot history,
// refs.
type Rows = BTreeMap<i64, (Option<i64>, i64, Option<i64>)>;
type LocMap = BTreeMap<i64, (i64, String, u64)>;

#[derive(Default)]
struct Oracle {
    name: &'static str,
    path: PathBuf,
    live: Rows,
    head: i64,
    next_rid: i64,
    history: BTreeMap<i64, Rows>,
    refs: BTreeMap<String, (At, i64)>,
    loc: LocMap,
}

fn run_sql(ctx: &mut SessionContext, stmt: &str) {
    ctx.execute_etl_sql(stmt)
        .unwrap_or_else(|e| panic!("{stmt}: {e}"));
}

fn verify_snapshot(
    ctx: &SessionContext,
    name: &str,
    path: &Path,
    at: At,
    snap_id: i64,
    rows: &Rows,
) -> LocMap {
    let suffix = match &at {
        At::Current => String::new(),
        At::SnapshotId(s) => format!(" AT (VERSION => {s})"),
        At::Branch(b) => format!(" AT (BRANCH => '{b}')"),
        At::Tag(t) => format!(" AT (TAG => '{t}')"),
        _ => unreachable!(),
    };
    let query = format!("SELECT id, p, v FROM {name}{suffix} ORDER BY id");
    let expected: Vec<_> = rows
        .iter()
        .map(|(&id, &(part, val, _))| {
            vec![
                Int64(id),
                part.map_or(Null(DataType::Int64), Int64),
                Int64(val),
            ]
        })
        .collect();
    assert_eq!(crate::query_rows(ctx, &query), expected, "{query}");

    let source = IcebergTableSource::open_at(name, path, at)
        .unwrap()
        .with_row_locator_and_lineage_columns("_file", "_pos", "_row_id")
        .unwrap();
    assert_eq!(source.active_snapshot_id(), Some(snap_id), "{query}");
    let (mut found, mut unique) = (BTreeMap::new(), BTreeSet::new());
    for m in source
        .plan_morsels(ScanPlanRequest::new(None, &[], 1024))
        .unwrap()
        .0
    {
        for batch in source.read_morsel(&m, 1024).unwrap() {
            let b = batch.compact();
            for i in 0..b.num_rows {
                let row = b.get_row(i);
                let [Int64(k), _, _, Utf8(file), Int64(pos), Int64(rid)] = row.as_slice() else {
                    panic!("{query}: {row:?}")
                };
                assert!(unique.insert(*rid), "{query}: duplicate _row_id {rid}");
                assert!(
                    found
                        .insert(*k, (*rid, file.clone(), u64::try_from(*pos).unwrap()))
                        .is_none()
                );
                if let Some(old) = rows[k].2 {
                    assert_eq!(*rid, old, "{query}: lineage drift on id={k}");
                }
            }
        }
    }
    assert_eq!(found.len(), rows.len(), "{query}");
    found
}

fn commit_and_record(ctx: &mut SessionContext, tbl: &mut Oracle, stmt: Option<&str>) {
    if let Some(sql) = stmt {
        run_sql(ctx, sql);
    }
    let meta = IcebergTableMetadata::load_from_table_dir(&tbl.path).unwrap();
    assert_eq!(meta.format_version, 3);
    tbl.head = meta.current_snapshot_id.unwrap();
    tbl.loc = verify_snapshot(ctx, tbl.name, &tbl.path, At::Current, tbl.head, &tbl.live);
    let next = meta.next_row_id.unwrap();
    assert!(next >= tbl.next_rid);
    for (k, row) in &mut tbl.live {
        if row.2.is_none() {
            let rid = tbl.loc[k].0;
            assert!((tbl.next_rid..next).contains(&rid));
            row.2 = Some(rid);
        }
    }
    tbl.next_rid = next;
    assert!(tbl.history.insert(tbl.head, tbl.live.clone()).is_none());
}

fn clone_at(ctx: &mut SessionContext, dst: &mut Oracle, src: &Oracle, suffix: &str, snap_id: i64) {
    let replace = if dst.history.is_empty() {
        ""
    } else {
        "OR REPLACE"
    };
    dst.live = src.history[&snap_id].clone();
    let stmt = format!(
        "CREATE {replace} TABLE {} CLONE {} {suffix} LOCATION '{}'",
        dst.name,
        src.name,
        dst.path.display()
    );
    commit_and_record(ctx, dst, Some(&stmt));
    let src_loc = verify_snapshot(
        ctx,
        src.name,
        &src.path,
        At::SnapshotId(snap_id),
        snap_id,
        &dst.live,
    );
    assert_eq!(
        dst.loc, src_loc,
        "zero-copy clone of {} at {snap_id}",
        src.name
    );
}

fn publish_refs(ctx: &mut SessionContext, tbl: &mut Oracle, tag: &str) {
    let (ver, path, mut meta) = load_existing_metadata_version(&tbl.path).unwrap().unwrap();
    let refs = meta.extra.get_mut("refs").unwrap();
    refs["dev"] = refs["main"].clone();
    refs[tag] = refs["main"].clone();
    refs[tag]["type"] = "tag".into();
    let prior = Some((meta.last_updated_ms, path.display().to_string()));
    write_metadata_and_hint(&tbl.path.join("metadata"), ver + 1, &meta, prior).unwrap();
    ctx.register_iceberg(tbl.name, &tbl.path, None).unwrap();
    tbl.refs
        .insert("dev".into(), (At::Branch("dev".into()), tbl.head));
    assert!(
        tbl.refs
            .insert(tag.into(), (At::Tag(tag.into()), tbl.head))
            .is_none()
    );
}

fn expire_and_gc(ctx: &mut SessionContext, tbl: &mut Oracle) {
    let before = IcebergTableMetadata::load_from_table_dir(&tbl.path).unwrap();
    ctx.set_write_origin(WriteOriginWire::Override);
    run_sql(
        ctx,
        &format!(
            "OPTIMIZE {} WITH (expire_snapshots = true, retain_last = 2, older_than = '0s', remove_orphans = true)",
            tbl.name
        ),
    );
    ctx.set_write_origin(WriteOriginWire::Adhoc);
    let after = IcebergTableMetadata::load_from_table_dir(&tbl.path).unwrap();
    let kept: BTreeSet<_> = after.snapshots.iter().map(|s| s.snapshot_id).collect();
    for s in before.snapshots.iter().rev().take(2) {
        assert!(kept.contains(&s.snapshot_id));
    }
    assert!(tbl.refs.values().all(|(_, id)| kept.contains(id)));
    tbl.history.retain(|id, _| kept.contains(id));
    assert_eq!(tbl.history.len(), kept.len());
    assert!(after.snapshots.len() < before.snapshots.len());
    verify_snapshot(ctx, tbl.name, &tbl.path, At::Current, tbl.head, &tbl.live);
}

fn verify_all_history_and_refs(ctx: &SessionContext, tbl: &Oracle) {
    verify_snapshot(ctx, tbl.name, &tbl.path, At::Current, tbl.head, &tbl.live);
    for (&id, rows) in &tbl.history {
        verify_snapshot(ctx, tbl.name, &tbl.path, At::SnapshotId(id), id, rows);
    }
    for (at, id) in tbl.refs.values() {
        verify_snapshot(ctx, tbl.name, &tbl.path, at.clone(), *id, &tbl.history[id]);
    }
}

#[test]
fn iceberg_v3_lifecycle_200_step_state_machine_oracle() {
    let tmp = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 1,
        ..Default::default()
    });
    let mk = |name| Oracle {
        name,
        path: tmp.path().join(name),
        ..Default::default()
    };
    let mut pairs = [(mk("plain"), mk("c1")), (mk("parts"), mk("c2"))];
    for ((src, _), part) in pairs.iter().zip(["", "PARTITION BY (p)"]) {
        run_sql(
            &mut ctx,
            &format!(
                "CREATE TABLE {} (id BIGINT NOT NULL, p BIGINT, v BIGINT NOT NULL) USING ICEBERG {part} LOCATION '{}'",
                src.name,
                src.path.display()
            ),
        );
    }

    let mut seed = 0x0004_01ce_u64;
    let creds = StorageCredentials::default();
    // 16 rounds × 13 mutations (+1 rejected overlapping write) = 208 committed lifecycle steps.
    for turn in 0..8i64 {
        for (src, clone) in &mut pairs {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let (t, c, base) = (src.name, clone.name, turn * 100);
            let victim = base + ((seed >> 32) % 3) as i64;
            let offset = ((seed >> 8) & 1) as i64;
            let (moved, gone) = (base + 4 + offset, base + 5 - offset);
            let delta = ((seed >> 16) % 91) as i64 + 1;

            // 1. Insert 16 rows (15 in partition 0 + 1 NULL partition).
            let vals: Vec<_> = (base..base + 16)
                .map(|id| {
                    let part = (id != base + 15).then_some(0);
                    src.live.insert(id, (part, id, None));
                    format!("({id},{},{id})", if part.is_some() { "0" } else { "NULL" })
                })
                .collect();
            commit_and_record(
                &mut ctx,
                src,
                Some(&format!("INSERT INTO {t} VALUES {}", vals.join(","))),
            );
            let version = src.head;

            // 2-3. Concurrent disjoint DELETE succeeds via OCC rebase; overlapping DELETE rejects.
            let mk_del = |k| {
                let (_, file, pos) = &src.loc[&k];
                let mut req = IcebergDmlRequest::new(src.head);
                req.conflict_policy = DmlConflictPolicy::Disjoint;
                req.deleted_positions.insert(file.clone(), vec![*pos]);
                req
            };
            assert_eq!(src.loc[&victim].1, src.loc[&(base + 3)].1);
            let (disjoint, overlap) = (mk_del(base + 3), mk_del(victim));
            src.live.remove(&victim).unwrap();
            commit_and_record(
                &mut ctx,
                src,
                Some(&format!("DELETE FROM {t} WHERE id = {victim}")),
            );
            let rep =
                commit_iceberg_dml_location(src.path.to_str().unwrap(), disjoint, &creds).unwrap();
            assert_eq!(
                (rep.committed, rep.deleted_rows, rep.dv_files_written),
                (true, 1, 1)
            );
            src.live.remove(&(base + 3)).unwrap();
            ctx.register_iceberg(t, &src.path, None).unwrap();
            commit_and_record(&mut ctx, src, None);
            let err = commit_iceberg_dml_location(src.path.to_str().unwrap(), overlap, &creds)
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::CasConflict, "{err}");

            // 4. Cross-partition UPDATE.
            let moved_row = src.live.get_mut(&moved).unwrap();
            moved_row.0 = Some(1);
            moved_row.1 += delta;
            commit_and_record(
                &mut ctx,
                src,
                Some(&format!(
                    "UPDATE {t} SET p = 1, v = v + {delta} WHERE id = {moved}"
                )),
            );

            // 5. MERGE using historical snapshot AT (VERSION => ...) covering DELETE + UPDATE +
            //    INSERT.
            let old = &src.history[&version];
            src.live.remove(&gone).unwrap();
            src.live.get_mut(&moved).unwrap().1 += old[&moved].1;
            let (vp, vv, _) = old[&victim];
            src.live.insert(victim, (vp, vv, None));
            commit_and_record(
                &mut ctx,
                src,
                Some(&format!(
                    "MERGE INTO {t} AS d USING \
                     (SELECT id,p,v FROM {t} AT (VERSION => {version}) WHERE id IN ({victim},{moved},{gone})) AS s \
                     ON d.id = s.id WHEN MATCHED AND s.id = {gone} THEN DELETE \
                     WHEN MATCHED THEN UPDATE SET v = d.v + s.v \
                     WHEN NOT MATCHED THEN INSERT (id,p,v) VALUES (s.id,s.p,s.v)"
                )),
            );

            // 6. High-density DELETE triggers CoW rewrite while preserving survivor lineage.
            let (lo, hi) = (base + 6, base + 12 + (seed >> 63) as i64);
            let orig_file = src.loc[&(base + 14)].1.clone();
            src.live.retain(|k, _| !(lo..=hi).contains(k));
            commit_and_record(
                &mut ctx,
                src,
                Some(&format!("DELETE FROM {t} WHERE id BETWEEN {lo} AND {hi}")),
            );
            assert_ne!(src.loc[&(base + 14)].1, orig_file, "expected CoW rewrite");

            // 7-12. OPTIMIZE, publish refs, CLONE via VERSION/BRANCH/TAG/head, diverge src & clone,
            // GC.
            commit_and_record(
                &mut ctx,
                src,
                Some(&format!("OPTIMIZE {t} WITH (DATA, FORCE)")),
            );
            let pinned = src.head;
            let tag = format!("v{turn}");
            publish_refs(&mut ctx, src, &tag);
            let suffix = match (turn + (seed & 1) as i64) % 4 {
                0 => format!("AT (VERSION => {pinned})"),
                1 => "AT (BRANCH => 'dev')".into(),
                2 => format!("AT (TAG => '{tag}')"),
                _ => String::new(),
            };
            if suffix.is_empty() {
                clone_at(&mut ctx, clone, src, &suffix, pinned);
            }
            src.live.get_mut(&moved).unwrap().1 += 1;
            commit_and_record(
                &mut ctx,
                src,
                Some(&format!("UPDATE {t} SET v = v + 1 WHERE id = {moved}")),
            );
            if !suffix.is_empty() {
                clone_at(&mut ctx, clone, src, &suffix, pinned);
            }
            clone.live.get_mut(&moved).unwrap().1 -= delta;
            commit_and_record(
                &mut ctx,
                clone,
                Some(&format!(
                    "UPDATE {c} SET v = v - {delta} WHERE id = {moved}"
                )),
            );
            clone.live.remove(&victim).unwrap();
            commit_and_record(
                &mut ctx,
                clone,
                Some(&format!("DELETE FROM {c} WHERE id = {victim}")),
            );
            expire_and_gc(&mut ctx, src);
        }
        if turn % 4 == 3 {
            for (src, clone) in &pairs {
                verify_all_history_and_refs(&ctx, src);
                verify_all_history_and_refs(&ctx, clone);
            }
        }
    }
}

#[test]
fn iceberg_v3_clone_gc_and_occ_rebase_oracle() {
    let tmp = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let mut src = Oracle {
        name: "src",
        path: tmp.path().join("src"),
        ..Default::default()
    };
    let mut clone = Oracle {
        name: "c1",
        path: tmp.path().join("c1"),
        ..Default::default()
    };
    run_sql(
        &mut ctx,
        &format!(
            "CREATE TABLE src (id BIGINT NOT NULL, p BIGINT, v BIGINT NOT NULL) USING ICEBERG LOCATION '{}'",
            src.path.display()
        ),
    );
    let insert_batch = |ctx: &mut SessionContext, tbl: &mut Oracle, base: i64| {
        let vals: Vec<_> = (base..base + 16)
            .map(|id| {
                tbl.live.insert(id, (Some(0), id, None));
                format!("({id},0,{id})")
            })
            .collect();
        commit_and_record(
            ctx,
            tbl,
            Some(&format!(
                "INSERT INTO {} VALUES {}",
                tbl.name,
                vals.join(",")
            )),
        );
    };
    insert_batch(&mut ctx, &mut src, 0);
    commit_and_record(&mut ctx, &mut src, Some("OPTIMIZE src WITH (DATA, FORCE)"));
    clone_at(&mut ctx, &mut clone, &src, "", src.head);
    clone.live.remove(&1).unwrap();
    commit_and_record(&mut ctx, &mut clone, Some("DELETE FROM c1 WHERE id = 1"));

    // Stage OPTIMIZE over the DV-deleted clone, then replace clone with pre-DV source snapshot.
    let config = iceberg::DataCompactionConfig {
        force_rewrite_all: true,
        ..Default::default()
    };
    let plan = iceberg::plan_data_compaction(&clone.path, &config).unwrap();
    assert_eq!((plan.total_delete_files_before, plan.groups.len()), (1, 1));
    let run = CompactionRun::start(&clone.path, true).unwrap().unwrap();
    let g = &plan.groups[0];
    let output = iceberg::execute_compaction_group(&iceberg::CompactionGroupTask {
        table_dir: clone.path.clone(),
        table_location: None,
        base_metadata_location: None,
        storage_credentials: vec![],
        base_snapshot_id: plan.base_snapshot_id,
        group_id: g.group_id,
        partition_spec_id: g.partition_spec_id,
        input_file_paths: g.input_file_paths.clone(),
        target_file_size_bytes: config.target_file_size_bytes,
        sort_by: vec![],
        encoder: config.encoder.clone(),
        staging_dir: run.staging_dir().to_owned(),
        run_id: run.run_id().into(),
        worker_id: 0,
    })
    .unwrap();
    clone_at(&mut ctx, &mut clone, &src, "", src.head);
    let err = iceberg::commit_data_compaction(&plan, vec![output]).unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");

    // Aggressive GC on source must still keep files shared with c1 alive.
    commit_and_record(&mut ctx, &mut src, Some("OPTIMIZE src WITH (DATA, FORCE)"));
    insert_batch(&mut ctx, &mut src, 100);
    expire_and_gc(&mut ctx, &mut src);
    ctx.register_iceberg("c1", &clone.path, None).unwrap();
    verify_all_history_and_refs(&ctx, &clone);
}
