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

use api::repl::history::*;
use goose_cli::test_utils as api;

#[test]
fn history_filters_credentials_and_leading_space() {
    for sensitive in [
        "",
        "  ",
        " SELECT 1;",
        "create secret x",
        "SELECT 1; .connect :memory:;",
        ".connect http://localhost --token fixture",
        "\\c :memory:;",
        "\\c http://localhost --token fixture",
        "CrEaTe   Or\nRePlAcE SECRET x",
        "CREATE /* comment */ SECRET x",
        "CREAT SECRET s (SECRET 'raw')",
        "SELECT * FROM (SECRET = 'raw')",
        "select 'PaSsWoRd'",
        "ACCESS_KEY x",
        "SECRET_KEY x",
        "KEY_ID 'AKIA'",
        "CLIENT_SECRET 'top-secret'",
        "SAS_TOKEN 'sv=2024'",
        "sEsSiOn_ToKeN x",
        "Bearer x",
        "SELECT * FROM READ_PARQUET('https://user:pass@example.com/a.parquet');",
        "SELECT * FROM READ_PARQUET('https://bucket.s3.amazonaws.com/a.parquet?X-Amz-Signature=deadbeef');",
    ] {
        assert!(!should_persist_history(sensitive), "{sensitive:?}");
    }
    assert!(!should_persist_history(
        r#"SELECT 1; secret demo iceberg { token = "example" };"#
    ));
    assert!(!should_persist_history(
        "# project defaults\nsecret demo azure { account_key = \"example\" }"
    ));
    assert!(should_persist_history("SELECT\n1;"));
    assert!(should_persist_history("SELECT secret_tier FROM items;"));
    assert!(should_persist_history("CREATE TABLE t (secret TEXT);"));
}

#[test]
fn history_persists_multiline_entries_with_private_permissions() {
    let home = std::env::temp_dir().join(goose_io::new_run_id());
    let explicit = home.join("nested").join("sql-history");
    let global = goose_ir::GlobalContext::isolated()
        .home_dir(home.clone())
        .build();
    {
        let _context = global.enter();
        assert_eq!(path(), Some(home.join(".goose_history")));
    }
    let global = goose_ir::GlobalContext::isolated()
        .home_dir(home.clone())
        .env("GOOSE_HISTORY", explicit.as_os_str())
        .build();
    let _context = global.enter();
    assert_eq!(path(), Some(explicit.clone()));

    for off in ["off", "OFF", "none", "False", "0"] {
        let global = goose_ir::GlobalContext::isolated()
            .home_dir(home.clone())
            .env("GOOSE_HISTORY", off)
            .build();
        let _context = global.enter();
        assert_eq!(path(), None, "{off}");
    }

    let mut history = ReplHistory::with_limit(api::repl::DEFAULT_HISTORY_SIZE);
    load(&mut history, &explicit).unwrap();
    let entry = "SELECT\n  1; -- one entry";
    assert!(history.add(entry));
    assert!(!history.add(entry));
    save(&mut history, &explicit).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            explicit.metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let mut reopened = ReplHistory::with_limit(api::repl::DEFAULT_HISTORY_SIZE);
    load(&mut reopened, &explicit).unwrap();
    assert_eq!(reopened.iter().collect::<Vec<_>>(), [entry]);
    clear(&mut reopened, Some(&explicit)).unwrap();
    assert!(reopened.is_empty());
    assert_eq!(std::fs::read(&explicit).unwrap(), b"#GOOSE_HISTORY_1\n");
    let after_clear = "SELECT\n  'back\\slash';";
    assert!(reopened.add(after_clear));
    save(&mut reopened, &explicit).unwrap();
    let mut reopened = ReplHistory::with_limit(api::repl::DEFAULT_HISTORY_SIZE);
    load(&mut reopened, &explicit).unwrap();
    assert_eq!(reopened.iter().collect::<Vec<_>>(), [after_clear]);

    std::fs::remove_file(&explicit).unwrap();
    save(&mut reopened, &explicit).unwrap();
    assert!(!explicit.exists());
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn concurrent_history_saves_preserve_sibling_directory_permissions() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&root).unwrap();
    std::thread::scope(|scope| {
        for worker in 0..8 {
            let dir = root.join(format!("worker_{worker}"));
            scope.spawn(move || {
                let hist_path = dir.join("history");
                for iter in 0..15 {
                    let mut hist = ReplHistory::with_limit(api::repl::DEFAULT_HISTORY_SIZE);
                    hist.add(&format!("SELECT {iter};"));
                    save(&mut hist, &hist_path).unwrap();
                    let sub = dir.join(format!("sub_{iter}"));
                    std::fs::create_dir_all(&sub).unwrap();
                    std::fs::write(sub.join("child.txt"), b"ok").unwrap();
                }
            });
        }
    });
    std::fs::remove_dir_all(root).unwrap();
}
