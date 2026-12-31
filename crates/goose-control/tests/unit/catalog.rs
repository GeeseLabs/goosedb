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
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_control::ControlPlane;
use goose_io::auth::JwtClaimsPolicy;
use goose_io::auth::JwtVerifier;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn delegated_catalog_forwards_identity_without_a_tenant() {
    let global = goose_ir::GlobalContext::isolated()
        .fixed_time(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .build();
    let mut control = ControlPlane::new(goose_control::ControlPlaneConfig {
        mode: "cli".into(),
        allow_local_paths: true,
        ..Default::default()
    })
    .with_global_context(global.clone());
    let jwt = serde_json::from_str::<serde_json::Value>(include_str!("../it/auth_vectors.json"))
        .unwrap()["tokens"]["HS256"]
        .as_str()
        .unwrap()
        .to_owned();
    let verifier = JwtVerifier::hmac(
        JwtClaimsPolicy {
            issuer: "urn:goose:test".into(),
            audience: "goose".into(),
            tenant_claim: "tenant".into(),
        },
        &[23; 32],
    )
    .unwrap();
    let (_, identity) = global.scope(verifier.verify_caller(&jwt)).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let spec = WorkspaceSpec::parse(&format!(
        r#"[auth.delegated]
type="passthrough"
[catalogs.lake]
type="iceberg_rest"
uri="http://{endpoint}"
auth="delegated"
read_only=false"#
    ))
    .unwrap();
    // Use an existing session so session_overlay cannot install the caller on our behalf.
    control
        .apply_workspace(&spec, TrustPosture::TrustedHost)
        .unwrap();
    control.set_caller_for_test(Some(identity));
    assert!(!control.has_tenant_for_test());
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let mock = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = tokio::io::BufReader::new(socket);
            let mut request = String::new();
            reader.read_line(&mut request).await.unwrap();
            let mut authorized = false;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                if line.trim().is_empty() {
                    break;
                }
                if let Some((key, value)) = line.split_once(':') {
                    authorized |= key.eq_ignore_ascii_case("authorization")
                        && value.trim() == format!("Bearer {jwt}");
                }
            }
            let (status, body) = if request.contains("/namespaces") {
                assert!(authorized);
                observed.fetch_add(1, Ordering::SeqCst);
                if request.contains("/tables/") {
                    ("404 Not Found", "{}")
                } else {
                    ("200 OK", r#"{"namespaces":[]}"#)
                }
            } else {
                ("200 OK", "{}")
            };
            let reply = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
        }
    });
    tokio::task::spawn_blocking(move || {
        let _ = control.catalog_view();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            control
                .resolve_catalog_table_error_for_test("lake.default.missing")
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    })
    .await
    .unwrap();
    mock.abort();
}

#[test]
fn iceberg_files_resolves_relocated_custom_data_file_and_goose_format() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_lakehouse::IcebergTableMetadata;
    use goose_lakehouse::iceberg::manifest::read_manifest_file;
    use goose_lakehouse::iceberg::manifest::read_manifest_list;
    use goose_lakehouse::iceberg::manifest::write_manifest_file;
    use goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location;
    use goose_lakehouse::iceberg::writer::IcebergTableWriter;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    use serde_json::json;

    let base = std::env::temp_dir().join(format!("goose_reloc_ice_{}", goose_io::new_run_id()));
    let orig = base.join("orig");
    let moved = base.join("moved");
    let goose_dir = base.join("ice_goose");
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(42)]).unwrap()],
    )
    .unwrap();
    IcebergTableWriter::write_table(&orig, &schema, &[batch], None, 1024, &[]).unwrap();

    let meta = IcebergTableMetadata::load_from_table_dir(&orig).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let ml_path =
        resolve_iceberg_path_with_location(&orig, Some(&meta.location), &snap.manifest_list);
    let m_entry = &read_manifest_list(&ml_path).unwrap()[0];
    let m_path =
        resolve_iceberg_path_with_location(&orig, Some(&meta.location), &m_entry.manifest_path);
    let mut entries = read_manifest_file(&m_path).unwrap();
    let old_data = resolve_iceberg_path_with_location(
        &orig,
        Some(&meta.location),
        &entries[0].data_file.file_path,
    );
    std::fs::create_dir_all(orig.join("custom")).unwrap();
    std::fs::rename(&old_data, orig.join("custom/one.parquet")).unwrap();
    entries[0].data_file.file_path =
        format!("{}/custom/one.parquet", meta.location.trim_end_matches('/'));
    write_manifest_file(
        &m_path,
        meta.current_schema().unwrap(),
        meta.active_partition_spec().unwrap(),
        &entries,
    )
    .unwrap();
    let mut list = read_manifest_list(&ml_path).unwrap();
    list[0].manifest_length = std::fs::metadata(&m_path).unwrap().len() as i64;
    goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta(
        &ml_path,
        &list,
        meta.format_version as u8,
        snap.snapshot_id,
        snap.parent_snapshot_id,
        snap.sequence_number.try_into().unwrap(),
    )
    .unwrap();
    std::fs::rename(&orig, &moved).unwrap();

    let batch2 = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let mut cfg = goose_lakehouse::sink::SinkConfig::new(&goose_dir)
        .with_iceberg_data_format(goose_lakehouse::iceberg::metadata::IcebergDataFormat::Goose);
    cfg.format = goose_lakehouse::sink::SinkFormat::Iceberg;
    cfg.write_mode = goose_lakehouse::sink::SinkWriteMode::ErrorIfExists;
    let stage =
        goose_lakehouse::sink::staging_dir_for(&goose_dir, &goose_lakehouse::sink::new_run_id());
    let mut writer =
        goose_lakehouse::sink::DriverSinkWriter::new(cfg.clone(), schema.clone(), &stage, 0, 0)
            .unwrap();
    writer.write_batch(&batch2).unwrap();
    goose_lakehouse::sink::commit_sink(&cfg, &schema, vec![writer.finish().unwrap()]).unwrap();

    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .catalog
        .register_iceberg("reloc", &moved, None)
        .unwrap();
    control
        .catalog
        .register_iceberg("ice_goose", &goose_dir, None)
        .unwrap();

    let reloc_files = control
        .execute_sql(
            "SELECT COUNT(*), SUM(record_count) FROM iceberg_files('reloc') WHERE content = 0",
            Some(1),
        )
        .unwrap();
    assert_eq!(reloc_files.rows, vec![vec![json!(1), json!(1)]]);

    let goose_files = control
        .execute_sql(
            "SELECT COUNT(*), SUM(record_count) FROM iceberg_files('ice_goose') WHERE content = 0",
            Some(1),
        )
        .unwrap();
    assert_eq!(goose_files.rows, vec![vec![json!(1), json!(2)]]);

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn session_owns_registration_stamps_and_catalog_revision_atomically() {
    let control = ControlPlane::new(goose_control::ControlPlaneConfig::default());
    let rev0 = control.catalog.read_session().catalog_revision;
    assert!(control.catalog.read_session().table_stamps().is_empty());

    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "id",
        goose_ir::DataType::Int64,
        false,
    )]);
    let record = control
        .catalog
        .register_memory("items", schema.clone(), Vec::new());
    let rev1 = control.catalog.read_session().catalog_revision;
    assert!(rev1 > rev0);
    {
        let session = control.catalog.read_session();
        let stamp = session
            .table_stamp("items")
            .expect("registered memory table carries a session stamp");
        assert_eq!(stamp.location, record.location);
        assert!(!stamp.revision.is_empty());
    }

    // Forking shares the stamp snapshot via CoW; mutating the fork never leaks to the parent.
    let mut forked = control.catalog.read_session().fork();
    assert_eq!(forked.catalog_revision, rev1);
    assert!(forked.table_stamp("items").is_some());
    forked.unregister_table("items");
    assert!(forked.table_stamp("items").is_none());
    assert!(forked.catalog_revision > rev1);
    assert!(
        control
            .catalog
            .read_session()
            .table_stamp("items")
            .is_some()
    );
    assert_eq!(control.catalog.read_session().catalog_revision, rev1);

    // Direct SQL DDL clears both the catalog source and session stamp while advancing revision.
    control.execute_sql("DROP TABLE items", None).unwrap();
    let rev2 = control.catalog.read_session().catalog_revision;
    assert!(rev2 > rev1);
    assert!(
        control
            .catalog
            .read_session()
            .table_stamp("items")
            .is_none()
    );
    assert!(control.catalog.get_table("items").is_none());

    // Replacing a stamped table via low-level session registration clears the stale stamp.
    control.catalog.register_memory("items", schema, Vec::new());
    assert!(
        control
            .catalog
            .read_session()
            .table_stamp("items")
            .is_some()
    );
    control.catalog.with_session_mut_for_test(|session| {
        session.register_memory("items", goose_ir::Schema::empty(), Vec::new());
    });
    assert!(
        control
            .catalog
            .read_session()
            .table_stamp("items")
            .is_none()
    );
}
