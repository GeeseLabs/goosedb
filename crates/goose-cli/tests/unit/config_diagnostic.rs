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
        ("output=[]", "settings.toml:1: output: expected a table"),
        (
            "[connection]\nlocal=[]",
            "settings.toml:2: connection.local: expected a named connection table",
        ),
        (
            "[output]\ntiming='sensitive value'",
            "settings.toml:2: output.timing: invalid field or value",
        ),
        (
            "[repl]\nedit_mod='sensitive value'",
            "settings.toml:2: repl.edit_mod: unknown field; did you mean 'edit_mode'?",
        ),
        (
            "[[access.tokens]]\ntoken='sensitive value'",
            "define client tokens under [[auth.tokens]], not [access]",
        ),
        (
            "[auth.catalogs.raw]\npublic=true",
            "define catalog permissions under [access.catalogs], not [auth]",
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
            "[repl]\nexpanded=true",
            "expected \"auto\", \"on\", or \"off\"",
        ),
        (
            "[repl]\npager='always'",
            "expected \"auto\", \"on\", or \"off\"",
        ),
    ] {
        let err = parse(text, path).unwrap_err().to_string();
        assert!(err.contains(want), "{err}");
        assert!(!err.contains("sensitive value"));
    }
}
