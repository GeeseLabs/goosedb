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

use std::fs;
use std::path::PathBuf;

// Build scripts have no runtime dependencies. Reuse the same host boundary.
#[path = "../goose-common/src/global.rs"]
pub mod global;

fn main() {
    const SYMBOLS: [&str; 16] = [
        "goose_version",
        "goose_abi_version",
        "goose_db_open",
        "goose_db_close",
        "goose_session_open",
        "goose_session_close",
        "goose_session_apply_workspace",
        "goose_session_import_arrow_stream",
        "goose_session_query_arrow_stream",
        "goose_session_query_arrow_stream_with_options",
        "goose_session_cancel",
        "goose_session_progress",
        "goose_session_job_progress",
        "goose_session_last_error",
        "goose_session_last_error_json",
        "goose_last_error_json",
    ];
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=../goose-common/src/global.rs");
    println!("cargo:rerun-if-changed=../../.cargo/goose-linker");
    let host = global::GlobalContext::builder_from_host().build();
    let target = host.env_var("CARGO_CFG_TARGET_OS").expect("target OS");
    let out = PathBuf::from(host.env_var_os("OUT_DIR").expect("build output directory"));
    match target.as_str() {
        "macos" => {
            let path = out.join("goose_dataframe.exports");
            let exports: String = SYMBOLS.iter().map(|name| format!("_{name}\n")).collect();
            fs::write(&path, exports).expect("write C ABI symbol list");
            println!(
                "cargo:rustc-cdylib-link-arg=-Wl,-exported_symbols_list,{}",
                path.display()
            );
            println!(
                "cargo:rustc-cdylib-link-arg=-Wl,-install_name,@rpath/libgoose_dataframe.dylib"
            );
        }
        "linux" | "android" | "freebsd" | "openbsd" | "netbsd" | "dragonfly" => {
            let path = out.join("goose_dataframe.version");
            let exports = SYMBOLS.join("; ");
            fs::write(&path, format!("{{ global: {exports}; local: *; }};\n"))
                .expect("write C ABI version script");
            println!(
                "cargo:rustc-cdylib-link-arg=-Wl,--version-script={}",
                path.display()
            );
            println!("cargo:rustc-cdylib-link-arg=-Wl,-soname,libgoose_dataframe.so");
        }
        _ => {}
    }
}
