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

use std::io::Write;

use api::job_ref::*;
use goose_cli::test_utils as api;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

fn job(id: &str, compute: Option<&str>, tag: Option<&str>) -> RecentJob {
    RecentJob {
        job_id: id.into(),
        compute: compute.map(Into::into),
        endpoint: None,
        tag: tag.map(Into::into),
        coordinator_id: Some(format!("coord-{id}")),
        state_id: None,
        submitted_at_ms: 1,
    }
}

#[test]
fn references_parse_ids_connections_and_tags() {
    assert_eq!(
        JobSpec::parse("job_01ABC").unwrap(),
        JobSpec::Id("job_01ABC".into())
    );
    assert_eq!(
        JobSpec::parse("sg:job_01ABC").unwrap(),
        JobSpec::Qualified {
            compute: "sg".into(),
            id: "job_01ABC".into()
        }
    );
    assert_eq!(
        JobSpec::parse("flock://dev:job_01ABC").unwrap(),
        JobSpec::Qualified {
            compute: "flock://dev".into(),
            id: "job_01ABC".into()
        }
    );
    assert_eq!(
        JobSpec::parse("@last").unwrap(),
        JobSpec::Tag("last".into())
    );
    assert_eq!(
        JobSpec::parse("@nightly-1").unwrap(),
        JobSpec::Tag("nightly-1".into())
    );
    for bad in [
        "",
        "SG:job_1",
        "sg:",
        ":job_1",
        "@",
        "@Bad",
        "sg:job/1",
        "a b",
        "x:y:z",
        "flock://:job_1",
        "flock://Bad:job_1",
        "flock://dev",
        "flock://dev:",
    ] {
        assert!(JobSpec::parse(bad).is_err(), "{bad}");
    }
    assert!(JobSpec::is_reference_syntax("@last"));
    assert!(JobSpec::is_reference_syntax("sg:job_1"));
    assert!(JobSpec::is_reference_syntax("flock://dev:job_1"));
    assert!(!JobSpec::is_reference_syntax("job_1"));
    assert!(!JobSpec::is_reference_syntax("./data.csv"));
    assert!(tag_name("daily").is_ok());
    assert!(tag_name("Daily").is_err());
}

#[test]
fn resolution_prefers_the_newest_matching_submission() {
    let history = vec![
        job("job_1", Some("sg"), Some("daily")),
        job("job_2", None, None),
        job("job_3", Some("sg"), Some("daily")),
        job("job_4", Some("eu"), None),
    ];
    let last = resolve(&JobSpec::Tag("last".into()), &history).unwrap();
    assert_eq!(last.job_id, "job_4");
    let daily = resolve(&JobSpec::Tag("daily".into()), &history).unwrap();
    assert_eq!(
        (daily.job_id.as_str(), daily.reference()),
        ("job_3", "sg:job_3".into())
    );
    assert!(resolve(&JobSpec::Tag("weekly".into()), &history).is_err());
    assert!(resolve(&JobSpec::Tag("last".into()), &[]).is_err());
    // History adds the coordinator for a known ID and leaves unknown IDs routable.
    let known = resolve(&JobSpec::Id("job_1".into()), &history).unwrap();
    assert_eq!(known.coordinator_id.as_deref(), Some("coord-job_1"));
    assert_eq!(known.compute.as_deref(), Some("sg"));
    let unknown = resolve(&JobSpec::Id("job_9".into()), &history).unwrap();
    assert_eq!((unknown.compute, unknown.coordinator_id), (None, None));
    let qualified = resolve(
        &JobSpec::Qualified {
            compute: "eu".into(),
            id: "job_1".into(),
        },
        &history,
    )
    .unwrap();
    assert_eq!(qualified.compute.as_deref(), Some("eu"));
    assert_eq!(qualified.coordinator_id, None);
}

#[test]
fn history_appends_skips_unknown_lines_and_compacts() {
    let host = goose_ir::GlobalContext::isolated().build();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state").join("recent_jobs.jsonl");
    record(&host, &path, job("job_1", Some("sg"), None)).unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"not json\n{\"job_id\":\"bad/id\"}\n")
        .unwrap();
    record(&host, &path, job("job_2", None, Some("t"))).unwrap();
    let loaded = load(&path).unwrap();
    assert_eq!(
        loaded.iter().map(|j| j.job_id.as_str()).collect::<Vec<_>>(),
        ["job_1", "job_2"]
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0);
    }
    for i in 0..2000 {
        record(&host, &path, job(&format!("job_n{i}"), None, None)).unwrap();
    }
    let loaded = load(&path).unwrap();
    assert!(loaded.len() <= 2000 && loaded.len() >= 1000);
    assert_eq!(loaded.last().unwrap().job_id, "job_n1999");
    assert!(load(&dir.path().join("missing.jsonl")).unwrap().is_empty());
}

#[test]
fn recent_job_affinity_prefers_state_id_and_skips_empty_values() {
    let mut entry = RecentJob {
        job_id: "job_1".into(),
        coordinator_id: Some("coord-1".into()),
        state_id: Some("state-1".into()),
        ..Default::default()
    };
    assert_eq!(entry.affinity(), Some("state-1"));

    entry.state_id = Some(String::new());
    assert_eq!(entry.affinity(), Some("coord-1"));

    entry.state_id = None;
    assert_eq!(entry.affinity(), Some("coord-1"));

    entry.coordinator_id = Some(String::new());
    assert_eq!(entry.affinity(), None);

    entry.coordinator_id = None;
    assert_eq!(entry.affinity(), None);

    entry.state_id = Some("state-2".into());
    assert_eq!(entry.affinity(), Some("state-2"));
}

#[test]
fn job_function_calls_ignore_strings_and_comments() {
    let sql = "SELECT * FROM job('sg:job_1') a JOIN JOB ( '@last' ) b USING (k) \
               WHERE note = 'job(''x'')' -- job('@c')\n/* job('@d') */";
    let calls = job_function_calls(sql);
    let refs: Vec<_> = calls.iter().map(|(_, r)| r.as_str()).collect();
    assert_eq!(refs, ["sg:job_1", "@last"]);
    assert_eq!(&sql[calls[0].0.clone()], "job('sg:job_1')");
    assert_eq!(&sql[calls[1].0.clone()], "JOB ( '@last' )");
    assert_eq!(job_function_calls("SELECT job FROM t")[..], []);
    assert_eq!(job_function_calls("SELECT 'unterminated")[..], []);
}

#[test]
fn job_function_calls_ignore_qualified_names() {
    assert_eq!(
        job_function_calls("SELECT * FROM schema.job('@last')")[..],
        []
    );
    assert_eq!(
        job_function_calls("SELECT * FROM db.schema . job('@last')")[..],
        []
    );
    let sql = "SELECT * FROM schema.job('@skip') a JOIN job('@keep') b USING (k)";
    let calls = job_function_calls(sql);
    let refs: Vec<_> = calls.iter().map(|(_, r)| r.as_str()).collect();
    assert_eq!(refs, ["@keep"]);
    assert_eq!(&sql[calls[0].0.clone()], "job('@keep')");
}

#[test]
fn result_cache_publishes_atomically_and_evicts_least_recently_used() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let dir = tempfile::tempdir().unwrap();
    let schema = std::sync::Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let rows: Vec<_> = (1..=3).map(ScalarValue::Int64).collect();
    let column = Vector::from_scalars(&DataType::Int64, &rows).unwrap();
    let batches = vec![RowVector::new(schema.clone(), vec![column]).unwrap()];
    let probe = ResultCache::with_root(&host, dir.path().join("probe"), u64::MAX);
    let size = std::fs::metadata(probe.put("s", "job_0", &schema, &batches).unwrap())
        .unwrap()
        .len();
    // Room for two results: the third evicts the least recently used one.
    let cache = ResultCache::with_root(&host, dir.path().join("jobs"), size * 2 + size / 2);
    let first = cache.put("state-a", "job_1", &schema, &batches).unwrap();
    let mut scoped = job("job_1", None, None);
    scoped.state_id = Some("state-a".into());
    assert_eq!(cache.get(&scoped).as_deref(), Some(first.as_path()));
    let second = cache.put("state-a", "job_2", &schema, &batches).unwrap();
    // Give the entries a known order independent of filesystem timestamp resolution.
    for (path, secs) in [(&first, 1_000_000_000), (&second, 1_000_000_010)] {
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs))
            .unwrap();
    }
    // Reading job_1 makes job_2 the eviction candidate.
    let unscoped = RecentJob {
        job_id: "job_1".into(),
        ..Default::default()
    };
    assert!(cache.get(&unscoped).is_some());
    let third = cache.put("coord-b", "job_3", &schema, &batches).unwrap();
    assert!(first.is_file() && third.is_file());
    assert!(!second.exists());
    assert!(
        std::fs::read_dir(first.parent().unwrap())
            .unwrap()
            .all(|e| !e.unwrap().file_name().to_string_lossy().ends_with(".tmp"))
    );
    assert!(cache.put("../x", "job_4", &schema, &batches).is_err());
    assert!(cache.put("s", "job/4", &schema, &batches).is_err());
    // A scope comes from the state ID, else the coordinator ID.
    scoped.state_id = None;
    assert_eq!(ResultCache::scope(&scoped), Some("coord-job_1"));
}

#[test]
fn job_commands_accept_references_and_tags() {
    use api::cli::Command;
    use api::cli::parse_cli_from;
    for args in [
        &["goose", "job", "wait", "@last"][..],
        &["goose", "job", "result", "sg:job_1", "--format", "jsonl"],
        &[
            "goose", "job", "result", "@daily", "--limit", "10", "--offset", "5",
        ],
        &["goose", "job", "result", "job_1", "-o", "out.goose"],
        &["goose", "sql", "--detach", "--tag", "daily", "SELECT 1"],
    ] {
        let cli = parse_cli_from(args.iter().copied()).unwrap_or_else(|e| panic!("{args:?}: {e}"));
        assert!(matches!(cli.command, Command::Job(_) | Command::Sql(_)));
    }
    for args in [
        &["goose", "job", "wait", "SG:job_1"][..],
        &["goose", "job", "preview", "@daily"],
        &["goose", "job", "fetch", "job_1"],
        &["goose", "job", "sql", "@daily", "SELECT 1"],
        &["goose", "sql", "--tag", "daily", "SELECT 1"],
    ] {
        assert!(parse_cli_from(args.iter().copied()).is_err(), "{args:?}");
    }
}

#[test]
fn sanitize_endpoint_and_record_redact_credentials_and_keep_adhoc_reference_bare() {
    assert_eq!(
        sanitize_endpoint("http://127.0.0.1:8080/"),
        Some("http://127.0.0.1:8080".into())
    );
    assert_eq!(
        sanitize_endpoint("https://alice:s3cret@coord.example.com:8443/?token=abc#frag"),
        Some("https://coord.example.com:8443".into())
    );
    assert_eq!(
        sanitize_endpoint("http://[::1]:9090/"),
        Some("http://[::1]:9090".into())
    );
    for rejected in ["", "not-a-url", "s3://bucket/path", "flock://dev"] {
        assert_eq!(sanitize_endpoint(rejected), None, "{rejected:?}");
    }

    let host = goose_ir::GlobalContext::isolated().build();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("recent_jobs.jsonl");
    let adhoc = RecentJob {
        job_id: "job_01ADHOC".into(),
        compute: None,
        endpoint: Some("http://user:topsecret@127.0.0.1:18080/?api_key=leak#frag".into()),
        tag: Some("my_etl".into()),
        coordinator_id: Some("coord-1".into()),
        state_id: None,
        submitted_at_ms: 42,
    };
    assert_eq!(adhoc.reference(), "job_01ADHOC");
    record(&host, &path, adhoc).unwrap();
    let raw = std::fs::read_to_string(&path).unwrap();
    assert!(!raw.contains("topsecret") && !raw.contains("leak"), "{raw}");
    let loaded = load(&path).unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(
        loaded[0].endpoint.as_deref(),
        Some("http://127.0.0.1:18080")
    );
    assert_eq!(
        resolve(&JobSpec::Tag("my_etl".into()), &loaded)
            .unwrap()
            .endpoint
            .as_deref(),
        Some("http://127.0.0.1:18080")
    );
}
