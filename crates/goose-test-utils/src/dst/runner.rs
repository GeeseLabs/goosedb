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

//! Environment parsing and multi-seed execution driver for `goose-dst`.

use std::fmt;
use std::ops::RangeInclusive;

use goose_ir::GlobalContext;

use crate::dst::FailureReport;
use crate::dst::Scenario;

/// An environment setting that `goose-dst` cannot run.
#[derive(Debug, PartialEq, Eq)]
pub enum OptionsError {
    NotUnsigned { key: &'static str, raw: String },
    UnknownScenario(String),
    SeedRangeOverflow { seed: u64, seeds: u64 },
}

impl fmt::Display for OptionsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotUnsigned { key, raw } => {
                write!(f, "{key} must be an unsigned integer, got {raw:?}")
            }
            Self::UnknownScenario(name) => {
                let names: Vec<_> = Scenario::ALL.iter().map(|s| s.name()).collect();
                write!(
                    f,
                    "GOOSE_DST_SCENARIO must be one of {}, got {name:?}",
                    names.join(", ")
                )
            }
            Self::SeedRangeOverflow { seed, seeds } => write!(
                f,
                "GOOSE_DST_SEED={seed} with GOOSE_DST_SEEDS={seeds} passes the last seed {}",
                u64::MAX
            ),
        }
    }
}

pub struct Options {
    pub seeds: RangeInclusive<u64>,
    scenarios: Vec<Scenario>,
}

impl Options {
    /// `seeds` consecutive seeds from `seed`; a count of zero runs one seed.
    pub fn new(seed: u64, seeds: u64, scenarios: Vec<Scenario>) -> Result<Self, OptionsError> {
        let last = seed
            .checked_add(seeds.max(1) - 1)
            .ok_or(OptionsError::SeedRangeOverflow { seed, seeds })?;
        Ok(Self {
            seeds: seed..=last,
            scenarios,
        })
    }
}

pub fn options(host: &GlobalContext) -> Result<Options, OptionsError> {
    let number = |key: &'static str, default: u64| -> Result<u64, OptionsError> {
        host.non_empty_env(key).map_or(Ok(default), |raw| {
            raw.trim()
                .parse()
                .map_err(|_| OptionsError::NotUnsigned { key, raw })
        })
    };
    let scenarios = match host.non_empty_env("GOOSE_DST_SCENARIO") {
        None => Scenario::ALL.to_vec(),
        Some(name) => {
            vec![Scenario::parse(name.trim()).ok_or(OptionsError::UnknownScenario(name))?]
        }
    };
    Options::new(
        number("GOOSE_DST_SEED", 0)?,
        number("GOOSE_DST_SEEDS", 1)?,
        scenarios,
    )
}

/// Report lines for every seed and scenario, stopping at the first failure.
pub fn run(options: &Options) -> Result<Vec<String>, (Vec<String>, Box<FailureReport>)> {
    let mut lines = Vec::new();
    for seed in options.seeds.clone() {
        for &scenario in &options.scenarios {
            match crate::dst::run(seed, scenario) {
                Ok(report) => lines.push(report.to_string()),
                Err(failure) => return Err((lines, failure)),
            }
        }
    }
    Ok(lines)
}
