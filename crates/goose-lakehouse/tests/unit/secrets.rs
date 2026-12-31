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

use goose_io::HttpUrlPolicy;
use goose_io::credentials::StorageCredentials;
use goose_io::test_utils::credentials::ScopedGrantTestExt;
use goose_lakehouse::secrets::*;
use goose_lakehouse::test_utils::secrets::*;

fn entries<const N: usize>(opts: [(&str, &str); N]) -> [(String, String); N] {
    opts.map(|(k, v)| (k.to_owned(), v.to_owned()))
}

#[test]
fn invalid_secret_options_name_the_field_without_echoing_its_value() {
    let failure = SecretSpec::new(
        "fixture",
        entries([
            ("ZZ_UNKNOWN", "sample-value"),
            ("AA_UNKNOWN", "sample-value"),
        ]),
    )
    .unwrap_err();
    assert_eq!(failure.code, goose_ir::ErrorCode::InvalidSql);
    assert_eq!(failure.message, "Unsupported secret option 'aa_unknown'");

    let failure = SecretSpec::new(
        "fixture",
        entries([
            ("TYPE", "oauth2"),
            (
                "OAUTH2_SERVER_URI",
                "https://host.example/token?view=sample-value",
            ),
        ]),
    )
    .unwrap_err();
    assert_eq!(failure.code, goose_ir::ErrorCode::InvalidSql);
    assert!(
        failure
            .message
            .contains("Invalid secret 'oauth2_server_uri' URL")
    );
    assert!(!failure.message.contains("sample-value"));

    let failure = SecretSpec::new(
        "fixture",
        entries([("KEY_ID", "x"), ("ACCESS_KEY_ID", "y")]),
    )
    .unwrap_err();
    assert_eq!(failure.message, "Duplicate secret option");
}

#[test]
fn scoped_registry_picks_longest_component_prefix_and_redacts_providers() {
    let mut registry = SecretRegistry::default();
    for (name, scope) in [
        ("broad", "s3://archive"),
        ("narrow", "s3a://archive/records"),
    ] {
        registry.insert(
            SecretSpec::new(
                name,
                entries([
                    ("SCOPE", scope),
                    ("KEY_ID", "sample-id"),
                    ("SECRET", "sample-value"),
                ]),
            )
            .unwrap(),
        );
    }
    let selected = registry
        .scoped("s3://archive/records/2026.parquet")
        .unwrap();
    assert_eq!(selected.metadata().name, "narrow");
    assert_eq!(
        registry
            .scoped("s3://archive/recordsother/1")
            .unwrap()
            .metadata()
            .name,
        "broad"
    );
    assert!(registry.scoped("s3://archive/%2e%2e/other").is_none());
    assert!(registry.scoped("s3://archive-other/records/1").is_none());
    assert!(
        registry
            .storage_credentials("s3://somewhere-else/1")
            .unwrap()
            .is_empty()
    );
    assert!(!format!("{selected:?} {selected} {registry:?}").contains("sample-value"));
}

#[test]
fn unscoped_secret_grants_sibling_data_without_exposing_operator_credentials() {
    let mut registry = SecretRegistry::default();
    for (name, scope) in [("root", None), ("limited", Some("s3://archive/special"))] {
        let mut options = entries([("key_id", "sample-id"), ("secret", "sample-value")]).to_vec();
        options.extend(scope.map(|value| ("scope".into(), value.into())));
        registry.insert(SecretSpec::new(name, options).unwrap());
    }
    assert_eq!(
        registry
            .scoped("s3://archive/special/file")
            .unwrap()
            .name_ref(),
        "limited"
    );
    assert_eq!(
        registry
            .for_object_location("s3://archive/special/file", true)
            .unwrap()
            .name_ref(),
        "limited"
    );
    let location = "s3://archive/metadata/v1.json";
    assert_eq!(registry.scoped(location).unwrap().name_ref(), "root");
    assert!(registry.for_object_location(location, true).is_none());
    let grants = registry.storage_credentials(location).unwrap();
    assert!(
        grants
            .for_location_now("s3://archive/data/0.parquet")
            .is_some()
    );
    assert!(
        grants
            .for_location_now("s3://other/data/0.parquet")
            .is_none()
    );
}

#[test]
fn accepts_aws_key_aliases_and_rejects_duplicate_canonical_options() {
    let aliases = SecretSpec::new(
        "aws",
        entries([
            ("ACCESS_KEY_ID", "sample-id"),
            ("secret_access_key", "sample-secret"),
        ]),
    )
    .unwrap();
    let identity = aliases.optional_aws_identity().unwrap().unwrap();
    assert!(identity.access_key_id == "sample-id" && identity.secret_access_key == "sample-secret");
    for (canonical, alias) in [("key_id", "access_key_id"), ("secret", "secret_access_key")] {
        let err =
            SecretSpec::new("dup", entries([(canonical, "one"), (alias, "two")])).unwrap_err();
        assert_eq!(err.message, "Duplicate secret option");
    }
}

#[test]
fn restricted_secrets_reject_ambient_and_file_sources_and_block_local_endpoints() {
    for provider in ["credential_chain", "env", "file"] {
        let error = SecretSpec::new("bad", entries([("provider", provider)])).unwrap_err();
        assert_eq!(error.message, "Secret PROVIDER must be config");
    }
    for (key, value) in [
        ("credential_path", "/operator/identity"),
        ("token_file", "/operator/token"),
        ("endpoint", "http://127.0.0.1:9000"),
    ] {
        let error = SecretSpec::new("bad", entries([(key, value)]))
            .unwrap()
            .confined()
            .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::AccessDenied);
    }
    let secret = SecretSpec::new(
        "scoped",
        entries([
            ("scope", "s3://archive"),
            ("endpoint", "https://objects.invalid"),
            ("key_id", "sample-id"),
            ("secret", "sample-value"),
        ]),
    )
    .unwrap()
    .confined()
    .unwrap();
    let grants = secret.storage_credentials("s3://archive/path").unwrap();
    let grants = StorageCredentials::from_wire_entries(grants.to_wire_entries()).unwrap();
    let grant = grants.for_location_now("s3://archive/object").unwrap();
    assert_eq!(
        grant.endpoint_policy(),
        HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
    );
}

#[test]
fn internal_secrets_are_operator_only_and_rejected_when_confined() {
    let invalid = SecretSpec::new("bad_internal", entries([("internal", "yes")])).unwrap_err();
    assert_eq!(invalid.message, "Secret INTERNAL must be true or false");

    let internal = SecretSpec::new(
        "shuffle_r2",
        entries([
            ("type", "r2"),
            ("scope", "s3://flock/shuffle/"),
            ("key_id", "sample-id"),
            ("secret", "sample-secret"),
            ("endpoint", "https://objects.invalid"),
            ("region", "auto"),
            ("internal", "true"),
        ]),
    )
    .unwrap();
    assert!(internal.is_internal());

    let confined_err = internal.clone().confined().unwrap_err();
    assert_eq!(confined_err.code, goose_ir::ErrorCode::AccessDenied);

    let mut registry = SecretRegistry::default();
    registry.insert(internal);
    assert!(registry.metadata().next().is_none());
    assert!(
        registry
            .for_object_location("s3://flock/shuffle/stage_1.bin", false)
            .is_none()
    );
    assert!(
        registry
            .for_object_location("s3://flock/shuffle/stage_1.bin", true)
            .is_none()
    );
    assert_eq!(
        registry
            .for_operator_location("s3://flock/shuffle/stage_1.bin")
            .unwrap()
            .name_ref(),
        "shuffle_r2"
    );
    assert_eq!(registry.get("shuffle_r2").unwrap().name_ref(), "shuffle_r2");
}
