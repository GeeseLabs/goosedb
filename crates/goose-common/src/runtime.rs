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

//! Seeded virtual time, domain-separated entropy, and a deterministic event queue.
//!
//! A [`SimRuntime`] installed on a [`GlobalContext`](crate::global::GlobalContext) replaces the
//! host's monotonic clock, randomness, and scheduling choices for every component that
//! reads them through the context. Without a runtime, the host services stay in effect
//! and none of these types are consulted.
//!
//! Components that model the outside world (network, storage) plug in by scheduling
//! typed [`SimEvent`]s on the runtime's timer wheel, drawing randomness from their own
//! [`EntropyDomain`], and asking [`SimRuntime::inject`] whether a [`FaultPoint`] fires.
//! Each of those decisions is recorded in the trace digest, so a seed replays the same
//! interleaving bit for bit.
//!
//! This module depends only on `std` and its parent module, because build scripts load
//! the host boundary, including this module, by path.

#[path = "runtime/clock.rs"]
mod clock;
#[path = "runtime/entropy.rs"]
mod entropy;
#[path = "runtime/sim.rs"]
mod sim;
#[path = "runtime/timer.rs"]
mod timer;

pub use clock::Clock;
pub use clock::SimClock;
pub use entropy::EntropyDomain;
pub use entropy::SplitMix64;
pub use sim::EventKind;
pub use sim::FailureKind;
pub use sim::FaultPoint;
pub use sim::SimConfig;
pub use sim::SimEvent;
pub use sim::SimFailure;
pub use sim::SimRuntime;
pub use sim::TraceRecord;
pub use sim::simulation_installed;
pub use timer::TimerId;
pub use timer::TimerWheel;
