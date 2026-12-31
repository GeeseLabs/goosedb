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

use goose_io::LocationPolicy;
use goose_lakehouse::mounts::*;
use goose_lakehouse::secrets::SecretRegistry;

#[test]
fn sample_mounts_preserve_parameters_and_need_no_path_authority() {
    let confined = LocationPolicy::confined(Vec::new());
    let uri = "sample://tpch?sf=0.1&seed=42";
    let sample = MountSpec::new(uri, None, [], &confined).unwrap();
    assert_eq!(sample.kind, MountKind::Sample);
    assert_eq!(sample.alias, "tpch");
    assert_eq!(sample.public_source(), uri);
    assert!(sample.read_only);
    let typed = MountSpec::new(
        "tpch",
        None,
        [
            ("type".into(), "sample".into()),
            ("scale_factor".into(), "0.1".into()),
            ("seed".into(), "42".into()),
        ],
        &confined,
    )
    .unwrap();
    assert_eq!(typed.sample(), sample.sample());
    assert_eq!(typed.public_source(), uri);
    for option in ["secret", "endpoint", "prefix", "warehouse", "format"] {
        assert!(MountSpec::new(uri, None, [(option.into(), "invalid".into())], &confined).is_err());
    }
}

#[test]
fn configures_mounts_without_discovery() {
    let mount = MountSpec::new(
        "https://catalog.invalid/data",
        Some("archive".into()),
        [("read_only".into(), "true".into())],
        &LocationPolicy::default(),
    )
    .unwrap();
    assert!(mount.read_only);
    assert_eq!(mount.kind, MountKind::IcebergRest);
    assert!(mount.rest_client(&SecretRegistry::default()).is_ok());
    let confined = LocationPolicy::confined(Vec::new());
    assert!(MountSpec::new("http://127.0.0.1:9", None, [], &confined).is_err());
}

#[test]
fn warehouse_is_specific_to_iceberg_rest_mounts() {
    let err = MountSpec::new(
        "/some/directory",
        None,
        [("warehouse".into(), "lake".into())],
        &LocationPolicy::default(),
    )
    .unwrap_err();
    assert_eq!(err.message, "WAREHOUSE requires an Iceberg REST mount");
}
