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

//! Emit the actual subset prices from a local query's traced optimizer invocation.
use std::error::Error;
use std::io;
use std::io::Read;

use goose_exec::ExecutionConfig;
use goose_lakehouse::workspace::TrustPosture;
use goose_session::SessionContext;
use serde_json::json;

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let workspace = args.next().ok_or("expected a workspace file path")?;
    let analyze = match args.next() {
        None => false,
        Some(flag) if flag == "--analyze" && args.next().is_none() => true,
        _ => return Err("usage: join-estimates <workspace> [--analyze]".into()),
    };
    let mut sql = String::new();
    io::stdin().read_to_string(&mut sql)?;
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1))
        .with_read_only(true);
    ctx.apply_workspace_text(
        &std::fs::read_to_string(workspace)?,
        TrustPosture::TrustedHost,
    )?;
    let (subsets, summary) = ctx.assess_join_estimates(&sql, analyze)?;
    let profile = summary.map(|s| {
        json!({"max_q_error": s.max_q_error, "matched": s.matched, "operators": s.operators,
               "bound_violations": s.bound_violations, "zero_actual": s.zero_actual})
    });
    let subsets: Vec<_> = subsets
        .into_iter()
        .map(|s| {
            json!({
                "component": s.component, "mask": s.mask, "cost_rows": s.cost_rows,
                "point": s.point, "upper": s.upper, "source": s.source, "leaf_columns": s.leaf_columns,
            })
        })
        .collect();
    serde_json::to_writer(
        io::stdout().lock(),
        &json!({"subsets":subsets, "profile":profile}),
    )?;
    Ok(())
}
