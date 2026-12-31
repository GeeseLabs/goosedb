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

use x::policy::globals::ambient_global_context_sites;
use x::policy::globals::process_singleton_sites;
use x::policy::globals::task_local_sites;
use x::policy::globals::thread_local_sites;
use x::policy::tokens::production_tokens;

#[test]
fn task_and_thread_local_detectors_count_individual_declarations_and_aliases() {
    let source = r#"
use tokio::task_local as local_task;
use std::thread_local as local_thread;

tokio::task_local! {
    static FOO: u32;
    pub(crate) static BAR: String;
}
local_task! {
    static ALIASED_TASK: usize;
}
std::thread_local! {
    static T1: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static T2: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}
local_thread! {
    static T3: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
fn false_positives(thread_local: usize, task_local: usize) -> bool {
    let _ = stringify!(thread_local! { static INERT: usize = 0; });
    let _ = stringify!(tokio::task_local! { static INERT_TASK: usize; });
    thread_local != 0 && task_local != 0
}
#[cfg(test)]
mod tests {
    thread_local! { static IGNORED: usize = 0; }
    tokio::task_local! { static ALSO_IGNORED: usize; }
}
"#;
    let tokens = production_tokens(source);
    assert_eq!(task_local_sites(&tokens).len(), 3);
    assert_eq!(thread_local_sites(&tokens).len(), 3);
    // Top-level local declarations inside thread_local!/task_local! are not process singletons.
    assert_eq!(process_singleton_sites(&tokens).len(), 0);
}

#[test]
fn process_singleton_detector_handles_aliases_arrays_initializers_and_fn_pointers() {
    let source = r#"
use std::sync::OnceLock as Slot;
use parking_lot::{Condvar, ReentrantMutex};

type CustomSlot<T> = std::sync::OnceLock<T>;

pub struct Reader {
    cached: std::sync::OnceLock<u64>,
    label: &'static str,
}
static TABLE: &[&str] = &["a", "b"];
static FN_PTR: fn() -> std::sync::OnceLock<u8> = make_lock;
static NESTED_FN_PTR: Option<fn() -> fn() -> std::sync::OnceLock<u8>> = None;
static OPT_FN: Option<fn(parking_lot::Mutex<u8>) -> Slot<u8>> = None;
static QUALIFIED_INERT: [u8; std::stringify!(OnceLock).len()] = [0; 8];
const LIMIT: usize = 64;

static POOL: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
static ALIASED: Slot<usize> = Slot::new();
static TYPEDEF: CustomSlot<usize> = CustomSlot::new();
static SELF_TYPEDEF: self::CustomSlot<usize> = CustomSlot::new();
static ARRAY_TUPLE: ([u8; 4], std::sync::atomic::AtomicU64) = ([0; 4], std::sync::atomic::AtomicU64::new(0));
static REENTRANT: ReentrantMutex<usize> = ReentrantMutex::new(0);
static COND: Condvar = Condvar::new();
static mut RAW: usize = 0;

thread_local! {
    static TLS_WITH_INIT_LEAK: usize = {
        static HIDDEN: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
        thread_local! {
            static NESTED_TLS: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
        }
        usize::from(*HIDDEN.get_or_init(|| 1))
    };
}

fn inert() {
    let _ = stringify!(static NOT_REAL: std::sync::OnceLock<u8> = std::sync::OnceLock::new(););
}
"#;
    let tokens = production_tokens(source);
    assert_eq!(thread_local_sites(&tokens).len(), 2);
    // POOL, ALIASED, TYPEDEF, SELF_TYPEDEF, ARRAY_TUPLE, REENTRANT, COND, RAW, HIDDEN = 9.
    assert_eq!(process_singleton_sites(&tokens).len(), 9);
}

#[test]
fn ambient_global_context_detector_catches_direct_aliased_and_fn_value_calls() {
    let source = r#"
use goose_ir::GlobalContext as Gc;
use goose_io::IoGlobalContext as IoGc;
use goose_vector::io_scheduler::HostIoScheduler;

fn calls() {
    let _ = goose_ir::GlobalContext::current();
    let _ = Gc::current();
    let _ = Option::None.unwrap_or_else(Gc::current);
    let _ = IoGc::current();
    let _ = HostIoScheduler::current();
}

fn allowed(host: &Gc) {
    let _ = goose_io::IoGlobalContext::of(host);
    let _ = HostIoScheduler::current_for_host(host);
    let _ = stringify!(GlobalContext::current());
}

#[cfg(test)]
mod tests {
    fn in_tests() {
        let _ = goose_ir::GlobalContext::current();
    }
}
"#;
    let tokens = production_tokens(source);
    assert_eq!(ambient_global_context_sites(&tokens).len(), 5);
}
