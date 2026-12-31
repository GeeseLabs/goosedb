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

use goose_cli::test_utils as api;
use goose_io::CacheSettings;
use goose_ir::GlobalContext;

use self::api::config::ExecutionSection;

/// Parses `flags` and resolves them for a one-shot command and for a node.
fn resolve(
    host: &[(&str, &str)],
    flags: &[&str],
    file: &ExecutionSection,
    scratch: Option<&Path>,
) -> [CacheSettings; 2] {
    let mut context = GlobalContext::isolated().host_file("/proc/self/mountinfo", "");
    for (key, value) in host {
        context = context.env(*key, *value);
    }
    let context = context.build();
    let _context = context.enter();
    let args = ["goose", "serve"].iter().chain(flags).copied();
    let Some(api::cli::Command::Serve(args)) = api::cli::parse_cli_from(args).unwrap().command
    else {
        panic!("expected serve");
    };
    [
        api::platform::resolve_cache_settings(&context, &args.cache, file, scratch).unwrap(),
        api::platform::resolve_node_cache_settings(&context, &args.cache, file, scratch).unwrap(),
    ]
}

#[test]
fn zero_disk_budget_disables_every_cache_directory() {
    let scratch = tempfile::tempdir().unwrap();
    let file = ExecutionSection {
        cache_dir: Some("/file/cache".into()),
        ..Default::default()
    };
    let env = [("GOOSE_CACHE_DIR", "/env/cache")];
    for dir in [&[][..], &["--cache-dir", "/x"], &["--cache-dir", "auto"]] {
        let flags = [dir, &["--cache-disk", "0"]].concat();
        for cache in resolve(&env, &flags, &file, Some(scratch.path())) {
            assert_eq!(cache.cache_dir, None, "{flags:?}");
            assert_eq!(cache.cache_disk_bytes, 0);
            assert!(cache.disabled());
            cache.validate().unwrap();
        }
    }
    let disabled = [("GOOSE_CACHE_DISK", "0"), ("GOOSE_CACHE_DIR", "/env/cache")];
    for cache in resolve(&disabled, &[], &file, Some(scratch.path())) {
        assert_eq!(cache.cache_dir, None);
    }
    // A flag overrides the environment in both directions.
    for cache in resolve(&disabled, &["--cache-disk", "1GiB"], &file, None) {
        assert_eq!(cache.cache_dir.as_deref(), Some(Path::new("/env/cache")));
    }
}

#[test]
fn explicit_directory_wins_over_scratch_and_detection() {
    let scratch = Path::new(env!("CARGO_MANIFEST_DIR"));
    let expected_scratch = CacheSettings::implicit_cache_dir(scratch);
    assert_eq!(expected_scratch, Some(scratch.join("cache")));
    let file = ExecutionSection::default();
    let flags = ["--cache-dir", "/x"];
    for cache in resolve(&[], &flags, &file, Some(scratch)) {
        assert_eq!(cache.cache_dir.as_deref(), Some(Path::new("/x")));
        assert!(!cache.cache_dir_detected);
    }
    // Without instance storage, `auto` falls through to the scratch directory's cache.
    for flags in [&[][..], &["--cache-dir", "auto"]] {
        for cache in resolve(&[], flags, &file, Some(scratch)) {
            assert_eq!(cache.cache_dir, expected_scratch);
            assert!(!cache.cache_dir_detected);
        }
        for cache in resolve(&[], flags, &file, None) {
            assert_eq!(cache.cache_dir, None);
        }
    }
}
