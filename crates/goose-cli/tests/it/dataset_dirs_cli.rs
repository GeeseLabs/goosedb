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

//! Dataset directories, CAS Hive text tables, partition encapsulation, and directory `.parq`
//! tables.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::process::Output;

use crate::common::CliFixture;

fn goose(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_goose"));
    command
        .current_dir(root)
        .env("HOME", root)
        .env("GOOSE_NO_CONFIG", "true");
    for name in ["WORKSPACE", "CATALOG", "CONNECT", "TOKEN", "PROFILE"] {
        command.env_remove(format!("GOOSE_{name}"));
    }
    crate::common::clear_agent_env(&mut command);
    command
}

fn output(root: &Path, args: &[&str]) -> Output {
    goose(root).args(args).output().unwrap()
}

fn run(root: &Path, args: &[&str]) -> String {
    let out = output(root, args);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{args:?}: {stderr}");
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn issue_1226_cas_hive_text_purge_partition_encapsulation_and_directory_parq_tables() {
    let home = CliFixture::new();
    let root = home.0.as_path();

    // 1. External PathOnlyHive CSV & JSONL registered in CAS catalog preserve existing Hive
    // partition values on INSERT INTO (zero NULL corruption).
    fs::create_dir_all(root.join("wh/ext_csv/dt=2026-01-01")).unwrap();
    fs::write(
        root.join("wh/ext_csv/dt=2026-01-01/part-00000.csv"),
        "id,name\n1,alice\n",
    )
    .unwrap();
    fs::create_dir_all(root.join("wh/ext_jsonl/dt=2026-01-01")).unwrap();
    fs::write(
        root.join("wh/ext_jsonl/dt=2026-01-01/part-00000.jsonl"),
        "{\"id\":1,\"name\":\"alice\"}\n",
    )
    .unwrap();
    let wh_uri = root.join("wh").to_string_lossy().replace('\\', "/");
    fs::write(
        root.join("cas.toml"),
        format!(
            "version = 1\n[catalogs.lake]\ntype = \"cas\"\nuri = \"{wh_uri}\"\nread_only = false\n"
        ),
    )
    .unwrap();

    let csv_loc = root.join("wh/ext_csv").to_string_lossy().replace('\\', "/");
    let jsonl_loc = root
        .join("wh/ext_jsonl")
        .to_string_lossy()
        .replace('\\', "/");
    run(
        root,
        &[
            "-w",
            "cas.toml",
            "-c",
            &format!(
                "CREATE SCHEMA lake.s; \
                 REGISTER TABLE lake.s.t_csv USING csv LOCATION '{csv_loc}'; \
                 INSERT INTO lake.s.t_csv VALUES (2, 'bob', DATE '2026-01-02');"
            ),
        ],
    );
    let rows_csv = run(
        root,
        &[
            "-w",
            "cas.toml",
            "--format",
            "csv",
            "-c",
            "SELECT id, name, CAST(dt AS VARCHAR) AS dt FROM lake.s.t_csv ORDER BY id;",
        ],
    );
    assert_eq!(
        rows_csv.replace("\r\n", "\n"),
        "id,name,dt\n1,alice,2026-01-01\n2,bob,2026-01-02\n"
    );

    run(
        root,
        &[
            "-w",
            "cas.toml",
            "-c",
            &format!(
                "REGISTER TABLE lake.s.t_jsonl USING jsonl LOCATION '{jsonl_loc}'; \
                 INSERT INTO lake.s.t_jsonl VALUES (2, 'bob', DATE '2026-01-02');"
            ),
        ],
    );
    let rows_jsonl = run(
        root,
        &[
            "-w",
            "cas.toml",
            "--format",
            "csv",
            "-c",
            "SELECT id, name, CAST(dt AS VARCHAR) AS dt FROM lake.s.t_jsonl ORDER BY id;",
        ],
    );
    assert_eq!(
        rows_jsonl.replace("\r\n", "\n"),
        "id,name,dt\n1,alice,2026-01-01\n2,bob,2026-01-02\n"
    );

    // 2. CAS generic `goose.partition_columns` is hidden from `system.table_properties`, protected
    // from `ALTER TABLE ... SET/UNSET PROPERTIES`, and `DROP TABLE ... PURGE` fails closed when a
    // foreign `_delta_log/` control directory is present.
    run(
        root,
        &[
            "-w",
            "cas.toml",
            "-c",
            "CREATE TABLE lake.s.p (id INT, region VARCHAR) USING parquet PARTITION BY (region) WITH ('team' = 'storage'); \
             INSERT INTO lake.s.p VALUES (1, 'us');",
        ],
    );
    let props_out = run(
        root,
        &[
            "-w",
            "cas.toml",
            "--format",
            "csv",
            "-c",
            "SELECT key, value FROM system.table_properties \
             WHERE catalog_name = 'lake' AND schema_name = 's' AND table_name = 'p' \
             ORDER BY key;",
        ],
    );
    assert_eq!(props_out.replace("\r\n", "\n"), "key,value\nteam,storage\n");

    for bad_sql in [
        "ALTER TABLE lake.s.p SET PROPERTIES ('goose.partition_columns' = '[\"id\"]');",
        "ALTER TABLE lake.s.p SET PROPERTIES ('goose.partition_columns' = '[\"region\"]');",
        "ALTER TABLE lake.s.p UNSET PROPERTIES IF EXISTS ('goose.partition_columns');",
    ] {
        let out = output(root, &["-w", "cas.toml", "-c", bad_sql]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains("reserved catalog property"),
            "{bad_sql}: {stderr}"
        );
    }

    let p_dir = fs::read_dir(root.join("wh/s"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("p-"))
        })
        .unwrap();
    let foreign_delta = p_dir.join("_delta_log/00000.json");
    fs::create_dir_all(foreign_delta.parent().unwrap()).unwrap();
    fs::write(&foreign_delta, "{}").unwrap();

    let refused = output(
        root,
        &["-w", "cas.toml", "-c", "DROP TABLE lake.s.p PURGE;"],
    );
    assert!(
        !refused.status.success() && foreign_delta.exists(),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    fs::remove_dir_all(p_dir.join("_delta_log")).unwrap();
    run(
        root,
        &["-w", "cas.toml", "-c", "DROP TABLE lake.s.p PURGE;"],
    );
    assert!(!p_dir.exists());

    // 3. Standalone partitioned CSV/JSONL `CREATE TABLE ... LOCATION '<dir>' AS ...; DROP TABLE ...
    //    PURGE;`
    // removes the dataset directory cleanly, and schema-only partitioned Parquet under `--catalog
    // <dir>` preserves `PARTITION BY` across separate CLI invocations.
    for fmt in ["csv", "jsonl"] {
        let dir_path = root.join(format!("standalone_{fmt}"));
        let dir_str = dir_path.to_string_lossy().replace('\\', "/");
        run(
            root,
            &[
                "--no-workspace",
                "-c",
                &format!(
                    "CREATE TABLE t_{fmt} USING {fmt} PARTITION BY (v) LOCATION '{dir_str}' \
                     AS SELECT 1 AS id, 'a' AS v; \
                     DROP TABLE t_{fmt} PURGE;"
                ),
            ],
        );
        assert!(!dir_path.exists(), "{fmt} directory still exists");
    }

    let dir_cat = root.join("dir_cat");
    fs::create_dir_all(&dir_cat).unwrap();
    let dir_cat_str = dir_cat.to_string_lossy().replace('\\', "/");
    run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "-c",
            "CREATE TABLE empty_part (id INT, region VARCHAR) USING parquet PARTITION BY (region);",
        ],
    );
    run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "-c",
            "INSERT INTO empty_part VALUES (10, 'apac');",
        ],
    );
    let part_after = run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "--format",
            "csv",
            "-c",
            "SELECT id, region FROM empty_part;",
        ],
    );
    assert_eq!(part_after.replace("\r\n", "\n"), "id,region\n10,apac\n");
    assert!(dir_cat.join("empty_part/region=apac").is_dir());

    // 4. `.parq` and `.pq` single-file COPY inference and `SHOW TABLES` + `SELECT` on directory
    //    catalogs.
    let a_parq = dir_cat
        .join("alpha.parq")
        .to_string_lossy()
        .replace('\\', "/");
    let b_pq = dir_cat.join("beta.pq").to_string_lossy().replace('\\', "/");
    fs::write(dir_cat.join("config.json"), "{\"ignore\":true}").unwrap();
    run(
        root,
        &[
            "--no-workspace",
            "-c",
            &format!(
                "COPY (SELECT 11 AS id) TO '{a_parq}'; \
                 COPY (SELECT 22 AS id) TO '{b_pq}';"
            ),
        ],
    );
    assert!(dir_cat.join("alpha.parq").is_file());
    assert!(dir_cat.join("beta.pq").is_file());

    let shown = run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "--format",
            "csv",
            "-c",
            "SHOW TABLES;",
        ],
    );
    assert!(shown.contains("alpha,"), "{shown}");
    assert!(shown.contains("beta,"), "{shown}");
    assert!(!shown.contains("config,"), "{shown}");

    let queried = run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "--format",
            "csv",
            "-c",
            "SELECT id FROM alpha UNION ALL SELECT id FROM beta ORDER BY id;",
        ],
    );
    assert_eq!(queried.replace("\r\n", "\n"), "id\n11\n22\n");
}
