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

//! Deterministic protocol simulation of concurrent Iceberg commits.
//!
//! Writers, `OPTIMIZE` and `remove_orphans` run the production commit paths against one table
//! while a seed orders their requests and injects refusals, lost requests and lost responses.
//! A failure names its seed, which replays the same history. Seeds that once found a defect stay
//! in the scripted cases below.

mod linearizability;
#[expect(
    dead_code,
    reason = "The simulation answers catalog requests itself and scripts its own faults"
)]
#[path = "../../../../goose-control/tests/it/common/mock_rest.rs"]
mod mock_rest;
mod table;
mod world;

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;

use goose_ir::ErrorCode;
use parking_lot::Mutex;

use self::table::Client;
use self::table::Outcome;
use self::table::PUBLICATIONS;
use self::table::Publication;
use self::table::stage;
use self::world::EPOCH_MS;
use self::world::Fault;
use self::world::Faults;
use self::world::Op;
use self::world::ScriptedFault;
use self::world::Step;
use self::world::World;
use crate::common::TestDir;
use crate::remote_storage::mock_s3;

const DAY_MS: i64 = 86_400_000;
/// Time between orphan passes. All passes of a run fit into the retention, so statements in
/// flight age by hours but stay protected.
const PASS_INTERVAL_MS: u64 = 6 * 3_600_000;
/// Worlds that run at once. They mostly wait for the retry backoff of the clients.
const PARALLEL_WORLDS: usize = 48;

/// Runs `check` for every publication and seed, and returns the results. A failure reports
/// every seed that failed, not only the first.
fn sweep<T: Send>(seeds: u64, check: impl Fn(u64, Publication) -> T + Sync) -> Vec<T> {
    let cases = (0..seeds).flat_map(|seed| PUBLICATIONS.map(|publication| (seed, publication)));
    let cases = Mutex::new(cases.collect::<Vec<_>>());
    let results = Mutex::new(Vec::new());
    let failures = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..PARALLEL_WORLDS {
            scope.spawn(|| {
                loop {
                    let Some((seed, publication)) = cases.lock().pop() else {
                        break;
                    };
                    let run = AssertUnwindSafe(|| check(seed, publication));
                    match std::panic::catch_unwind(run) {
                        Ok(result) => results.lock().push(result),
                        Err(_) => failures.lock().push((seed, publication)),
                    }
                }
            });
        }
    });
    let failures = failures.into_inner();
    assert!(failures.is_empty(), "failed seeds, see above: {failures:?}");
    results.into_inner()
}

/// What each actor of a run does.
#[derive(Clone, Copy, Debug)]
enum Role {
    /// Appends this many batches, one statement after the other.
    Append(usize),
    /// Compacts the table this many times.
    Optimize(usize),
    /// Removes orphans this many times, hours apart. Before each pass one aged object is planted.
    RemoveOrphans(usize),
}

struct Run {
    publication: Publication,
    conflicts: usize,
    trace: Vec<Step>,
    appends: Vec<Outcome<i64>>,
    optimizes: Vec<Outcome<Option<i64>>>,
    unused: Vec<ScriptedFault>,
}

const BATCH: i64 = 5;

/// Runs one actor for each role in lockstep over a table of three small files, then checks
/// every row, the snapshot chain and every object left behind.
fn simulate(seed: u64, publication: Publication, roles: &[Role], faults: Faults) -> Run {
    struct CloseWorld<'a>(&'a World);
    impl Drop for CloseWorld<'_> {
        fn drop(&mut self) {
            self.0.close();
        }
    }

    let dir = TestDir::new("iceberg-simulation");
    let world = World::start(seed, faults);
    let _close_world = CloseWorld(&world);
    if publication == Publication::Rest {
        let request = serde_json::json!({"namespace": ["ns"]});
        world.catalog.reply("POST", "/v1/namespaces", "", &request);
    }
    let batch = |number: usize| {
        let first = number as i64 * BATCH;
        let ids: Vec<i64> = (first..first + BATCH).collect();
        let file = stage(dir.path(), &format!("part-{number}.parquet"), &ids);
        (ids, file)
    };
    let mut batches = Vec::new();
    world.operate(|| {
        let operator = Client::new(&world, publication, None);
        operator.create();
        for number in 0..3 {
            let (ids, file) = batch(number);
            batches.push((ids, operator.append(&file)));
        }
    });
    let fresh = Client::new(&world, publication, None).key("data/in-flight.parquet");
    world.plant(&fresh, EPOCH_MS - DAY_MS / 24);

    enum Done {
        Appends(Vec<(Vec<i64>, Outcome<i64>)>),
        Optimizes(Vec<Outcome<Option<i64>>>),
        Orphans,
    }
    let mut number = batches.len();
    let mut actors: Vec<Box<dyn FnOnce() -> Done + Send + '_>> = Vec::new();
    for (actor, role) in roles.iter().enumerate() {
        let client = Client::new(&world, publication, Some(actor));
        actors.push(match *role {
            Role::Append(count) => {
                let staged: Vec<_> = (number..number + count).map(batch).collect();
                number += count;
                Box::new(move || {
                    let run = |(ids, file)| (ids, client.append(&file));
                    Done::Appends(staged.into_iter().map(run).collect())
                })
            }
            Role::Optimize(count) => {
                Box::new(move || Done::Optimizes((0..count).map(|_| client.optimize()).collect()))
            }
            Role::RemoveOrphans(count) => Box::new(move || {
                for pass in 0..count {
                    client.world.advance_ms(PASS_INTERVAL_MS);
                    let folder = ["data", "metadata"][pass % 2];
                    let orphan = client.key(&format!("{folder}/orphan-{pass}.parquet"));
                    client
                        .world
                        .plant(&orphan, client.world.now_ms() - 2 * DAY_MS);
                    let report = client
                        .remove_orphans(DAY_MS)
                        .or_else(|_| client.remove_orphans(DAY_MS))
                        .unwrap();
                    // A concurrent compaction retry can move the injected fault onto
                    // this best-effort DELETE. Check the actual object after a lost reply.
                    if report.orphan_files_deleted == 0 {
                        client.remove_orphans(DAY_MS).unwrap();
                    }
                    assert!(
                        client
                            .world
                            .deleted_by(actor)
                            .iter()
                            .any(|(key, _)| key == &orphan),
                        "seed {seed}: {report:?}"
                    );
                    assert!(report.orphan_paths[0].ends_with(&orphan), "seed {seed}");
                }
                Done::Orphans
            }),
        });
    }
    let done = world.run(actors);

    // A failed statement leaves nothing behind unless its commit may still have landed.
    let mut uncertain = BTreeSet::new();
    let (mut appends, mut optimizes) = (Vec::new(), Vec::new());
    for (actor, done) in done.into_iter().enumerate() {
        let failed = match done {
            Done::Appends(results) => {
                appends.extend(results.iter().map(|(_, outcome)| *outcome));
                let failed = results.iter().filter_map(|(_, o)| o.err()).collect();
                batches.extend(results);
                failed
            }
            Done::Optimizes(results) => {
                let failed: Vec<_> = results.iter().filter_map(|o| o.err()).collect();
                optimizes.extend(results);
                failed
            }
            Done::Orphans => Vec::new(),
        };
        if failed.contains(&ErrorCode::CommitUnknown) {
            uncertain.insert(Some(actor));
        }
    }
    world.operate(|| {
        let operator = Client::new(&world, publication, None);
        let table = operator.inspect();
        operator.check_history(&table, &batches);
        for (actor, role) in roles.iter().enumerate() {
            if !matches!(role, Role::RemoveOrphans(_)) {
                continue;
            }
            for (key, age) in world.deleted_by(actor) {
                assert!(
                    age >= DAY_MS && !table.reachable.contains(&key),
                    "seed {seed} {publication:?}: removed live {key} of age {age} ms\n{}",
                    operator.history(),
                );
            }
        }
        let mut left = operator.unreferenced(&table);
        // A compaction that lost to another writer keeps its data files: a repeated commit
        // request could refer to files that the first one published. They age like orphans.
        left.retain(|key| !uncertain.contains(&world.owner(key)) && !key.contains("/compact-"));
        assert_eq!(
            left,
            std::slice::from_ref(&fresh),
            "seed {seed} {publication:?}: leaked objects after {appends:?} {optimizes:?}\n{}",
            operator.history(),
        );
    });
    // Once the retention passed, removing orphans leaves exactly the live files.
    world.advance_ms(4 * DAY_MS as u64);
    world.operate(|| {
        let operator = Client::new(&world, publication, None);
        operator.remove_orphans(DAY_MS).unwrap();
        let table = operator.inspect();
        operator.check_history(&table, &batches);
        assert_eq!(operator.unreferenced(&table), [""; 0], "seed {seed}");
    });
    world.close();
    Run {
        publication,
        conflicts: world.conflicts(),
        trace: world.trace(),
        unused: world.unused_faults(),
        appends,
        optimizes,
    }
}

/// Checks that the seeds reach every interesting result, so a sweep cannot pass by never
/// meeting a conflict.
fn assert_reached<T>(outcomes: &[Outcome<T>], errors: &[ErrorCode]) {
    assert!(outcomes.iter().any(Result::is_ok));
    for error in errors {
        let reached = outcomes.iter().any(|o| o.as_ref().err() == Some(error));
        assert!(reached, "no seed ends in {error:?}");
    }
}

#[test]
fn concurrent_appends_are_linearizable() {
    let runs = sweep(8, |seed, publication| {
        let writers = [Role::Append(2); 3];
        simulate(seed, publication, &writers, Faults::Seeded(3))
    });
    for publication in PUBLICATIONS {
        let runs = runs.iter().filter(|run| run.publication == publication);
        let conflicts: usize = runs.map(|run| run.conflicts).sum();
        assert!(conflicts > 0, "no writers of {publication:?} ever met");
    }
    let outcomes: Vec<_> = runs.into_iter().flat_map(|run| run.appends).collect();
    assert_reached(&outcomes, &[ErrorCode::CommitUnknown, ErrorCode::Transport]);
}

#[test]
fn appends_survive_concurrent_compaction() {
    let runs = sweep(6, |seed, publication| {
        let roles = [Role::Append(2), Role::Append(2), Role::Optimize(2)];
        simulate(seed, publication, &roles, Faults::Seeded(2))
    });
    let outcomes: Vec<_> = runs.into_iter().flat_map(|run| run.optimizes).collect();
    assert_reached(&outcomes, &[]);
    assert!(!outcomes.contains(&Err(ErrorCode::CasConflict)));
}

#[test]
fn orphan_removal_spares_files_in_flight() {
    sweep(5, |seed, publication| {
        let roles = [
            Role::Append(2),
            Role::Append(2),
            Role::Optimize(1),
            Role::RemoveOrphans(3),
        ];
        simulate(seed, publication, &roles, Faults::Seeded(1))
    });
}

#[test]
fn a_seed_replays_its_history() {
    sweep(2, |seed, publication| {
        let roles = [Role::Append(2), Role::Append(1), Role::Optimize(1)];
        let run = || simulate(seed, publication, &roles, Faults::Seeded(3));
        let (first, second) = (run(), run());
        assert_eq!(first.trace, second.trace, "seed {seed} {publication:?}");
        let statuses = |run: &Run| run.appends.iter().map(|o| o.err()).collect::<Vec<_>>();
        assert_eq!(
            statuses(&first),
            statuses(&second),
            "seed {seed} {publication:?}"
        );
    });
}

/// Minimal histories of defects that the seeded runs found. Each script loses one response, or
/// refuses one commit, at the point where a client drew the wrong conclusion.
#[test]
fn lost_responses_neither_corrupt_nor_leak() {
    use Fault::*;
    use Publication::*;
    let append = Role::Append(1);
    let optimize = Role::Optimize(1);
    let pointer = "/ns/events.json";
    let commit = "/ns/tables/events";
    let landed = &[][..];
    let denied = &[ErrorCode::AuthRequired][..];
    let lost = &[ErrorCode::Transport][..];
    let unknown = &[ErrorCode::CommitUnknown][..];
    type Script = Vec<ScriptedFault>;
    type Case<'a> = (&'a str, Publication, Vec<Role>, Script, &'a [ErrorCode]);
    // An upload whose first response is lost and whose repetition is denied.
    let upload = |object| -> Script {
        vec![
            (0, Op::Upload, object, RefuseApplied(500)),
            (0, Op::Upload, object, Refuse(403)),
        ]
    };
    // A replayed commit after which the catalog cannot be read.
    let mut unverified: Script = vec![(0, Op::Publish, commit, RefuseApplied(409))];
    unverified.extend([(0, Op::Read, commit, Refuse(503)); 8]);
    let mut cases: Vec<Case<'_>> = Vec::new();
    for role in [append, optimize] {
        cases.extend([
            (
                "the pointer moved, its response was lost",
                Pointer,
                vec![role],
                vec![(0, Op::Publish, pointer, DropApplied)],
                landed,
            ),
            (
                "the pointer moved, the store reported an error",
                Pointer,
                vec![role],
                vec![(0, Op::Publish, pointer, RefuseApplied(500))],
                landed,
            ),
            (
                "a gateway replayed the commit and reported the conflict",
                Rest,
                vec![role],
                vec![(0, Op::Publish, commit, RefuseApplied(409))],
                landed,
            ),
            (
                "a replayed commit cannot be verified",
                Rest,
                vec![role],
                unverified.clone(),
                unknown,
            ),
        ]);
        for publication in PUBLICATIONS {
            let manifest = match role {
                Role::Append(_) => "-manifest.avro",
                _ => "-data-0000.avro",
            };
            for object in [manifest, "-manifest-list.avro", ".parquet"] {
                let name = "an upload landed, its repetition was denied";
                cases.push((name, publication, vec![role], upload(object), denied));
                let name = "an upload landed, its response was lost";
                let script = vec![(0, Op::Upload, object, DropApplied)];
                // The writer of compacted files repeats an upload whose response was lost.
                let repeated = matches!(role, Role::Optimize(_)) && object == ".parquet";
                let expected = if repeated { landed } else { lost };
                cases.push((name, publication, vec![role], script, expected));
            }
        }
    }
    for role in [append, optimize] {
        for (name, fault, expected) in [
            ("the staged metadata file never arrived", Drop, lost),
            (
                "the metadata file was staged, its response was lost",
                DropApplied,
                landed,
            ),
        ] {
            let script = vec![(0, Op::Publish, ".metadata.json", fault)];
            cases.push((name, Pointer, vec![role], script, expected));
        }
    }
    cases.push((
        "the pointer did not move",
        Pointer,
        vec![append],
        vec![(0, Op::Publish, pointer, Refuse(412))],
        landed,
    ));
    // Other writers build on a commit before its own client learns that it landed.
    for (publication, object) in [
        (Store, "/v5.metadata.json"),
        (Pointer, pointer),
        (Rest, commit),
    ] {
        for role in [append, optimize] {
            for others in [1, 2] {
                cases.push((
                    "the commit landed and was superseded before its response was lost",
                    publication,
                    vec![role, Role::Append(others)],
                    vec![(0, Op::Publish, object, RefuseApplied(500))],
                    landed,
                ));
            }
        }
    }
    let failures: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = cases
            .into_iter()
            .map(|(name, publication, roles, script, expected)| {
                let label = format!("{name}: {publication:?} {roles:?} {:?}", script[0]);
                let case = move || {
                    let run = simulate(7, publication, &roles, Faults::Script(script));
                    let appends = run.appends.iter().filter_map(|outcome| outcome.err());
                    let optimizes = run.optimizes.iter().filter_map(|outcome| outcome.err());
                    let errors: Vec<_> = appends.chain(optimizes).collect();
                    assert_eq!(errors, expected);
                    // Reading the catalog stops at the attempt limit of its client.
                    assert!(
                        run.unused.iter().all(|(_, op, ..)| *op == Op::Read),
                        "{:?}",
                        run.unused
                    );
                };
                (label, scope.spawn(case))
            })
            .collect();
        let join = |(label, thread): (String, std::thread::ScopedJoinHandle<'_, ()>)| {
            thread.join().is_err().then_some(label)
        };
        threads.into_iter().filter_map(join).collect()
    });
    assert!(failures.is_empty(), "{failures:#?}");
}
