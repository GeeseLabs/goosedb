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

use api::config::diagnostic::*;
use goose_cli::test_utils as api;
#[test]
fn locations_use_key_paths_and_hide_values() {
    let path = Path::new("settings.toml");
    for (text, want) in [
        ("client=[]", "settings.toml:1: client: expected a table"),
        (
            "[connection]\nlocal=[]",
            "settings.toml:2: connection.local: expected a named connection table",
        ),
        (
            "[client]\ntiming='sensitive value'",
            "settings.toml:2: client.timing: invalid field or value",
        ),
        (
            "[client]\nedit_mod='sensitive value'",
            "settings.toml:2: client.edit_mod: unknown field; did you mean 'edit_mode'?",
        ),
        (
            "[repl]\nhistory_size=100",
            "unknown section '[repl]'; consolidated into [client]",
        ),
        (
            "[output]\ntiming=true",
            "unknown section '[output]'; consolidated into [client]",
        ),
        (
            "[cache]\ncache_disk='1GiB'",
            "unknown section '[cache]'; consolidated into [execution]",
        ),
        (
            "[pool]\nscale_out_threshold='32MiB'",
            "unknown section '[pool]'; consolidated into [server]",
        ),
        (
            "[access]\ndefault_deny=true",
            "unknown section '[access]'; define catalog permissions inline under [auth] / [auth.catalogs]",
        ),
        (
            "[auth]\npolicies_dir='/etc/goose/policies.d'",
            "unknown field 'policies_dir'; define catalog policies inline under [auth.catalogs]",
        ),
        (
            "[[auth.tokens]]\ntoken='sensitive value'\ntenant='acme'",
            "missing required field 'subject'",
        ),
        (
            "[[auth.tokens]]\ntoken='sensitive value'\nsubject='alice'\nsecret_extra='sensitive value'",
            "unknown field 'secret_extra'; expected one of:",
        ),
        (
            "[connection.prod]\nendpoint='http://127.0.0.1:8080'\ntoken_env='sensitive value'",
            "use 'token_file' (or the GOOSE_TOKEN environment variable)",
        ),
        (
            "[client]\nexpanded=true",
            "expected \"auto\", \"on\", or \"off\"",
        ),
        ("[client]\npager='always'", "unknown field 'pager'"),
    ] {
        let err = parse(text, path).unwrap_err().to_string();
        assert!(err.contains(want), "{err}");
        assert!(!err.contains("sensitive value"));
    }
}
