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

//! Three-arm study of distributed adaptive stage planning on four local TCP workers:
//! adaptive planning off, the default adaptive rules, and the default rules plus the
//! committed-input build swap. It runs the 22 TPC-H queries and three synthetic joins
//! whose static estimates are wrong, checks that every arm returns the same rows and
//! prints per-query wall time, peak stage memory, shuffle bytes and decision counts.
//!
//! ```sh
//! GOOSE_AQE_STUDY_SF=1 GOOSE_AQE_STUDY_REPS=3 cargo test --release -p goose-control \
//!   --test it aqe_study -- --ignored --nocapture
//! ```

use std::path::Path;
use std::path::PathBuf;

use goose_control::batches_to_json_rows;
use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::metrics::AqeCounters;
use goose_exec::metrics::ExecutionProfile;
use goose_exec::metrics::shuffle::ShuffleMetric;

use crate::common::start_local_worker;

const WORKERS: usize = 4;
const DRIVERS_PER_WORKER: usize = 2;

/// Synthetic inputs. `a`/`b` and `c1`/`c2` are equal columns, so a conjunction over both
/// is estimated as independent while it selects as much as one of its terms.
const SYNTHETIC_TABLES: [(&str, &str); 2] = [
    (
        "s_fact",
        "CREATE TABLE s_fact AS SELECT x AS f_id, (x * 7919) % 1999993 AS k, x % 10 AS a, \
         x % 10 AS b, CASE WHEN x % 2 = 0 THEN 0 ELSE x % 2000000 END AS sk, \
         'fact-payload-' || CAST(x AS VARCHAR) || '-abcdefghijklmnopqrstuvwxyz' AS payload \
         FROM range(0, 20000000) t(x)",
    ),
    (
        "s_dim",
        "CREATE TABLE s_dim AS SELECT x AS k, x % 100 AS c1, x % 100 AS c2, \
         'dim-' || CAST(x AS VARCHAR) AS d_name FROM range(0, 2000000) t(x)",
    ),
];

const SYNTHETIC_QUERIES: [(&str, &str); 3] = [
    (
        "S1 inner, correlated build filter",
        "SELECT d.k, d.d_name, f.f_id, f.payload FROM s_dim d JOIN s_fact f ON d.k = f.k \
         WHERE d.c1 < 20 AND f.a = 3 AND f.b = 3",
    ),
    (
        "S2 left outer, correlated build filter",
        "SELECT d.k, d.c1, f.f_id, f.payload FROM s_dim d LEFT JOIN \
         (SELECT * FROM s_fact WHERE a = 7 AND b = 7 AND f_id % 3 <> 0) f ON d.k = f.k \
         WHERE d.c1 < 20",
    ),
    (
        "S3 skewed probe, filtered small build",
        "SELECT count(*), sum(f.f_id), sum(d.k) FROM s_fact f JOIN s_dim d ON f.sk = d.k \
         WHERE d.c1 = 0 AND d.c2 = 0",
    ),
];

#[derive(Clone, Copy)]
enum Arm {
    Off,
    Aqe,
    Swap,
}

impl Arm {
    const ALL: [Self; 3] = [Self::Off, Self::Aqe, Self::Swap];

    fn label(self) -> &'static str {
        match self {
            Self::Off => "AQE off",
            Self::Aqe => "AQE",
            Self::Swap => "AQE+swap",
        }
    }

    fn config(self, base: &ExecutionConfig) -> ExecutionConfig {
        let mut config = base.clone();
        config.aqe_enabled = !matches!(self, Self::Off);
        config.aqe_swap_build_ratio = match self {
            Self::Swap => goose_exec::config::DEFAULT_AQE_SWAP_BUILD_RATIO,
            Self::Off | Self::Aqe => 0,
        };
        config
    }
}

#[derive(Default)]
struct Sample {
    wall_ms: Vec<f64>,
    peak_bytes: u64,
    exchange_stage_peak_bytes: u64,
    shuffle_bytes: u64,
    aqe: AqeCounters,
    rows: Vec<String>,
}

fn setting<T: std::str::FromStr>(name: &str, default: T) -> T {
    goose_ir::GlobalContext::current()
        .env_var(name)
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn attach(ctx: &mut SessionContext, warehouse: &Path) {
    let dsl = format!(
        "[defaults]\ncatalog='warehouse'\n[catalogs.warehouse]\ntype='directory'\nuri={}\nread_only=false",
        serde_json::to_string(warehouse).unwrap()
    );
    ctx.apply_workspace(
        &crate::common::workspace(&dsl),
        goose_io::workspace::TrustPosture::TrustedHost,
    )
    .unwrap();
}

fn prepare(warehouse: &Path, sf: f64) {
    let marker = warehouse.join("READY");
    if marker.exists() {
        return;
    }
    std::fs::create_dir_all(warehouse).unwrap();
    let mut local = SessionContext::new();
    attach(&mut local, warehouse);
    local
        .execute_etl_sql(&format!("CALL load_sample('tpch', sf = {sf})"))
        .unwrap();
    for (_, sql) in SYNTHETIC_TABLES {
        local.execute_etl_sql(sql).unwrap();
    }
    std::fs::write(marker, b"ok").unwrap();
}

fn shuffle_bytes(profile: &ExecutionProfile) -> u64 {
    profile.shuffle.as_ref().map_or(0, |shuffle| {
        shuffle
            .edges
            .values()
            .chain([&shuffle.omitted])
            .filter_map(|counters| counters.get(&ShuffleMetric::SentWireBytes))
            .sum()
    })
}

/// Largest per-worker peak among stages that read only exchanges, which isolates join and
/// aggregation state from scan decode buffers.
fn exchange_stage_peak(profile: &ExecutionProfile) -> u64 {
    profile
        .stage_telemetry
        .iter()
        .filter(|stage| {
            stage
                .worker_samples
                .iter()
                .all(|s| s.bytes_scanned == 0 && s.decoded_scan_bytes == 0)
        })
        .flat_map(|stage| stage.worker_samples.iter().map(|s| s.peak_memory_bytes))
        .max()
        .unwrap_or(0)
}

fn run_once(ctx: &SessionContext, sql: &str, sample: &mut Sample) {
    let start = fastant::Instant::now();
    let output = ctx
        .fork()
        .execute_etl_sql(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    let wall_ms = start.elapsed().as_secs_f64() * 1_000.0;
    let SqlOutput::Rows {
        schema,
        batches,
        profile,
    } = output
    else {
        panic!("{sql}: expected rows");
    };
    let (_, rows, _, truncated) = batches_to_json_rows(&schema, &batches, usize::MAX);
    assert!(!truncated);
    let mut rows: Vec<_> = rows
        .into_iter()
        .map(|row| serde_json::to_string(&row).unwrap())
        .collect();
    // SQL leaves the order of ties unspecified.
    rows.sort_unstable();
    sample.wall_ms.push(wall_ms);
    // Decisions and byte counts are deterministic for one arm; keep the last repetition.
    sample.peak_bytes = profile.peak_memory_bytes;
    sample.exchange_stage_peak_bytes = exchange_stage_peak(&profile);
    sample.shuffle_bytes = shuffle_bytes(&profile);
    sample.aqe = profile.aqe;
    sample.rows = rows;
}

fn median(values: &[f64]) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[sorted.len() / 2]
}

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn decisions(c: &AqeCounters) -> String {
    format!(
        "promote={} decline={} skew={}({}b) coalesce={}(-{}w) leaf1={} swap={} auto_bar={}",
        c.broadcast_promotions,
        c.broadcast_declines,
        c.skew_splits,
        c.skew_hot_buckets,
        c.bucket_coalesces,
        c.coalesced_workers_released,
        c.small_leaf_collapses,
        c.build_swaps,
        c.auto_materialization_barriers,
    )
}

fn add(total: &mut AqeCounters, c: &AqeCounters) {
    total.broadcast_promotions += c.broadcast_promotions;
    total.broadcast_declines += c.broadcast_declines;
    total.skew_splits += c.skew_splits;
    total.skew_hot_buckets += c.skew_hot_buckets;
    total.bucket_coalesces += c.bucket_coalesces;
    total.coalesced_workers_released += c.coalesced_workers_released;
    total.small_leaf_collapses += c.small_leaf_collapses;
    total.build_swaps += c.build_swaps;
    total.auto_materialization_barriers += c.auto_materialization_barriers;
}

/// Runs each query in every arm, interleaving arms within a repetition so host drift
/// affects all arms alike, and reports one line per query and arm.
fn study(group: &str, queries: &[(String, String)], base: &ExecutionConfig, warehouse: &Path) {
    let reps: usize = setting("GOOSE_AQE_STUDY_REPS", 3);
    let contexts: Vec<_> = Arm::ALL
        .iter()
        .map(|arm| {
            let mut ctx = SessionContext::with_config(arm.config(base));
            attach(&mut ctx, warehouse);
            ctx
        })
        .collect();
    let mut totals = [(); 3].map(|_| (0.0f64, 0u64, 0u64, AqeCounters::default(), 0u64));
    let mut mismatches = Vec::new();
    println!("\n## {group} ({WORKERS} workers x {DRIVERS_PER_WORKER} drivers, median of {reps})");
    println!(
        "query | arm | wall ms | peak MiB | exchange-stage peak MiB | shuffle MiB | rows | decisions"
    );
    for (name, sql) in queries {
        let mut samples: Vec<Sample> = Arm::ALL.iter().map(|_| Sample::default()).collect();
        // One unmeasured warm-up per arm fills metadata and page caches.
        for ctx in &contexts {
            run_once(ctx, sql, &mut Sample::default());
        }
        for _ in 0..reps {
            for (ctx, sample) in contexts.iter().zip(&mut samples) {
                run_once(ctx, sql, sample);
            }
        }
        for (i, (arm, sample)) in Arm::ALL.iter().zip(&samples).enumerate() {
            let wall = median(&sample.wall_ms);
            println!(
                "{name} | {} | {wall:.1} | {:.1} | {:.1} | {:.1} | {} ({} with NULL) | {}",
                arm.label(),
                mib(sample.peak_bytes),
                mib(sample.exchange_stage_peak_bytes),
                mib(sample.shuffle_bytes),
                sample.rows.len(),
                sample
                    .rows
                    .iter()
                    .filter(|row| row.contains("null"))
                    .count(),
                decisions(&sample.aqe),
            );
            totals[i].0 += wall;
            totals[i].1 = totals[i].1.max(sample.peak_bytes);
            totals[i].2 += sample.shuffle_bytes;
            add(&mut totals[i].3, &sample.aqe);
            totals[i].4 = totals[i].4.max(sample.exchange_stage_peak_bytes);
        }
        for (arm, sample) in Arm::ALL.iter().zip(&samples).skip(1) {
            if sample.rows != samples[0].rows {
                mismatches.push(format!("{name}: {} differs from AQE off", arm.label()));
            }
        }
    }
    println!("\n### {group} totals");
    println!(
        "arm | sum of median wall ms | max peak MiB | max exchange-stage peak MiB | shuffle MiB | decisions"
    );
    for (arm, (wall, peak, shuffle, counters, stage_peak)) in Arm::ALL.iter().zip(&totals) {
        println!(
            "{} | {wall:.1} | {:.1} | {:.1} | {:.1} | {}",
            arm.label(),
            mib(*peak),
            mib(*stage_peak),
            mib(*shuffle),
            decisions(counters)
        );
    }
    println!(
        "row parity: {}/{} queries",
        queries.len() - mismatches.len(),
        queries.len()
    );
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

#[test]
#[ignore = "release-mode experiment; generates TPC-H data and runs for minutes"]
fn aqe_study() {
    let sf: f64 = setting("GOOSE_AQE_STUDY_SF", 1.0);
    let root: PathBuf = setting(
        "GOOSE_AQE_STUDY_DIR",
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/aqe-study"),
    );
    let warehouse = root.join(format!("sf{sf}"));
    let start = fastant::Instant::now();
    prepare(&warehouse, sf);
    println!(
        "data ready in {:.1}s at {}",
        start.elapsed().as_secs_f64(),
        warehouse.display()
    );

    let workers: Vec<_> = (0..WORKERS)
        .map(|_| start_local_worker(DRIVERS_PER_WORKER))
        .collect();
    let base = ExecutionConfig::default()
        .with_num_drivers(DRIVERS_PER_WORKER)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(|worker| worker.addr()).collect(),
        });

    let only: String = setting("GOOSE_AQE_STUDY_ONLY", String::new());
    if only.is_empty() || only == "tpch" {
        let tpch: Vec<_> = (1..=22)
            .map(|n| {
                let sql = goose_sample::lookup_sample_query("tpch", n).unwrap();
                (format!("Q{n:02}"), sql.to_owned())
            })
            .collect();
        study(&format!("TPC-H SF{sf}"), &tpch, &base, &warehouse);
    }
    if only.is_empty() || only == "synthetic" {
        // Static planning never broadcasts here, so each join starts as a hash join over two
        // shuffled inputs and only the adaptive rules can change its distribution.
        let synthetic_base = ExecutionConfig {
            broadcast_threshold_bytes: 0,
            ..base
        };
        let synthetic: Vec<_> = SYNTHETIC_QUERIES
            .iter()
            .map(|(name, sql)| ((*name).to_owned(), (*sql).to_owned()))
            .collect();
        study(
            "Synthetic misestimated joins",
            &synthetic,
            &synthetic_base,
            &warehouse,
        );
    }
}
