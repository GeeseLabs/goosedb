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

use goose_io::test_utils::policy::*;

#[cfg(unix)]
#[test]
fn confined_write_checks_lexical_parent_and_rejects_symlink_targets_with_suffixes() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let allowed = dir.join("allowed");
    let outside = dir.join("outside");
    let target = allowed.join("data");
    std::fs::create_dir_all(&target).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    let outside_link = outside.join("link");
    let inside_link = allowed.join("link");
    for link in [&outside_link, &inside_link] {
        std::os::unix::fs::symlink(&target, link).unwrap();
    }
    let policy = LocationPolicy::confined(vec![allowed.canonicalize().unwrap()]);
    for (path, suffix) in [
        (&allowed, ""),
        (&outside_link, ""),
        (&outside_link, "/"),
        (&inside_link, "/"),
        (&inside_link, "/."),
    ] {
        let location = format!("{}{suffix}", path.display());
        assert_eq!(
            policy.check_write_path(&location).unwrap_err().code,
            goose_ir::ErrorCode::AccessDenied,
            "{location}"
        );
    }
    assert!(policy.check_write_path(target.to_str().unwrap()).is_ok());
    let child_via_allowed_alias = inside_link.join("new.csv");
    assert!(
        policy
            .check_write_path(child_via_allowed_alias.to_str().unwrap())
            .is_ok()
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn metadata_destinations_and_loopback_are_blocked_by_policy() {
    let default = HttpUrlPolicy::default();
    let confined = HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
    for url in [
        "http://192.0.0.192",
        "http://[::169.254.169.254]",
        "http://[::ffff:0:169.254.169.254]",
        "http://[2002:a9fe:a9fe::]",
        "http://[64:ff9b::169.254.169.254]",
        "http://169.254.1.2",
        "http://[fe80::1]",
        "http://[fd00:ec2::254]",
        "http://100.100.100.200",
        "http://metadata.google.internal.",
        "http://metadata.goog",
        "http://test.metadata.google.internal.",
        "http://[::ffff:169.254.1.2]",
    ] {
        assert!(default.validate_http_url(url).is_err(), "{url}");
        assert!(confined.validate_http_url(url).is_err(), "{url}");
    }
    for url in [
        "http://10.0.0.1",
        "http://172.16.0.1",
        "http://192.168.1.1",
        "http://100.64.0.1",
        "http://0.1.2.3",
        "http://[::ffff:0.1.2.3]",
        "http://[64:ff9b::10.0.0.1]",
        "http://[fec0::1]",
        "http://198.19.0.1",
        "http://[fc00::1]",
        "http://[fd12::1]",
        "http://[::ffff:10.0.0.1]",
        "http://127.0.0.2",
        "http://[::1]",
        "http://[::ffff:127.0.0.1]",
        "http://localhost.",
        "http://x.localhost",
        "http://0.0.0.0",
        "http://[::]",
    ] {
        assert!(default.validate_http_url(url).is_ok(), "{url}");
        assert!(confined.validate_http_url(url).is_err(), "{url}");
    }
    assert!(confined.validate_http_url("https://example.com").is_ok());
    assert!(
        confined
            .validate_http_url("http://[2001:4860:4860::8888]")
            .is_ok()
    );
}

#[cfg(unix)]
#[test]
fn confinement_checks_existing_paths_and_creatable_targets() {
    let temp = std::env::temp_dir().join(goose_io::new_run_id());
    let allowed = temp.join("allowed");
    let other = temp.join("other");
    std::fs::create_dir_all(&allowed).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("private.csv"), b"x\n1\n").unwrap();
    std::os::unix::fs::symlink(&other, allowed.join("link")).unwrap();
    let policy = LocationPolicy::confined(vec![allowed.canonicalize().unwrap()]);
    for file in [
        other.join("private.csv"),
        other.join("new.csv"),
        allowed.join("link/private.csv"),
        allowed.join("link/new.csv"),
        allowed.join("missing/../new.csv"),
    ] {
        let location = file.to_str().unwrap();
        assert!(policy.check_read_path(location).is_err(), "{location}");
        assert!(policy.check_write_path(location).is_err(), "{location}");
    }
    assert!(
        policy
            .check_write_path(allowed.join("new.csv").to_str().unwrap())
            .is_ok()
    );
    assert!(
        policy
            .check_read_path(other.join("*.csv").to_str().unwrap())
            .is_err()
    );
    std::fs::remove_dir_all(temp).unwrap();
}
