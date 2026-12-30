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

//! Runs deterministic simulation scenarios for one or more seeds.
//!
//! `GOOSE_DST_SEED` selects the first seed (default 0), `GOOSE_DST_SEEDS` the number of
//! consecutive seeds (default 1), and `GOOSE_DST_SCENARIO` one scenario (default all).
//! A seed range that would pass `u64::MAX` is rejected with exit status 2.
//! Each passing run prints one report line. The first failure prints a structured
//! report with the replay command and exits with status 1.

use std::process::ExitCode;

use goose_ir::GlobalContext;
use goose_test_utils::dst::runner::options;
use goose_test_utils::dst::runner::run;

fn main() -> ExitCode {
    let host = GlobalContext::builder_from_host().build();
    let options = match options(&host) {
        Ok(options) => options,
        Err(error) => {
            eprintln!("goose-dst: {error}");
            return ExitCode::from(2);
        }
    };
    match run(&options) {
        Ok(lines) => {
            for line in lines {
                println!("{line}");
            }
            ExitCode::SUCCESS
        }
        Err((lines, failure)) => {
            for line in lines {
                println!("{line}");
            }
            println!("DST FAILURE");
            println!("{failure}");
            ExitCode::FAILURE
        }
    }
}
