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

use std::collections::BTreeSet;

use x::policy::allowlists::DISCARDED_RESERVATION_ALLOWLIST;
use x::policy::allowlists::Ratchet;
use x::policy::check_file;
use x::policy::check_source;
use x::policy::memory::SPILL_DATA_POOL_CHARGES;
use x::policy::memory::check_spill_isolation;
use x::policy::memory::discarded_reservation_sites;
use x::policy::tokens::production_tokens;

const LIB: &str = "crates/goose-exec/src/lib.rs";

#[test]
fn rejects_silently_discarded_memory_reservation_results() {
    for bad in [
        "fn f(r: &mut R) { let _ = r.try_grow(16); }",
        "fn f(r: &mut R) { let _ = r.try_resize(0); }",
        "fn f(r: &mut R) { let (_) = r.try_grow(16); }",
        "fn f(r: &mut R) { let _: Result<(), E> = r.try_resize(16); }",
        "fn f(r: &mut R) { let _ = r.try_grow(16).ok(); }",
        "fn f(r: &mut R) { let _ = r.try_resize(16).is_ok(); }",
        "fn f(r: &mut R) { r.try_grow(16).ok(); }",
        "fn f(r: &mut R) { r.try_resize(16).ok(); }",
        "fn f(r: &mut R) { r.try_grow(16).map_err(wrap).ok(); }",
        "fn f(r: &mut R) { r.try_grow(16).unwrap_or(()); }",
        "fn f(r: &mut R) { r.try_resize(16).unwrap_or_default(); }",
        "fn f(r: &mut R) { r.try_grow(16).map_err(wrap).unwrap_or(()); }",
        "fn f(r: &mut R) { r.try_resize(16).ok().unwrap_or_default(); }",
        "fn f(r: &mut R) { let _ = r.try_grow(16).map_err(wrap); }",
        "fn f(r: &mut R) { drop(r.try_grow(16)); }",
        "fn f(r: &mut R) { drop(r.try_grow(16).ok()); }",
        "fn f(r: &mut R) { std::mem::drop(r.try_resize(16)); }",
        "fn f(r: &mut R) { let _ = { work(); r.try_grow(16) }; }",
        "fn f(r: &mut R) { let _ = { r.try_resize(16).ok(); 0 }; }",
        "fn f(r: &mut R) { let _ = if cond { r.try_grow(16) } else { Ok(()) }; }",
        "fn f(r: &mut R) { let _ = if cond { Ok(()) } else { r.try_resize(16) }; }",
    ] {
        let err = check_source(LIB, bad).unwrap_err();
        assert!(
            err.contains("do not silently discard MemoryReservation::try_grow/try_resize"),
            "{bad}: {err}"
        );
        assert!(
            check_source("crates/goose-exec/tests/a.rs", bad).is_ok(),
            "{bad}"
        );
        assert!(check_file(LIB, bad, true).is_ok(), "{bad}");
        let in_test = format!("#[cfg(test)] mod tests {{ {bad} }}");
        assert!(check_source(LIB, &in_test).is_ok(), "{bad}");
    }

    // `let _ = r.try_grow(16).ok();` and `let _ = r.try_grow(16).unwrap_or(());`
    // each count as one site, not two.
    for single in [
        "fn f(r: &mut R) { let _ = r.try_grow(16).ok(); }",
        "fn f(r: &mut R) { let _ = r.try_grow(16).unwrap_or(()); }",
        "fn f(r: &mut R) { let _ = r.try_resize(16).unwrap_or_default(); }",
    ] {
        assert_eq!(
            discarded_reservation_sites(&production_tokens(single)).len(),
            1,
            "{single}"
        );
    }

    for good in [
        "fn f(r: &mut R) -> Result<(), E> { r.try_grow(16)?; Ok(()) }",
        "fn f(r: &mut R) -> Result<(), E> { r.try_resize(16)?; Ok(()) }",
        "fn f(r: &mut R) -> Option<()> { r.try_grow(16).ok()?; Some(()) }",
        "fn f(r: &mut R) -> Option<()> { r.try_resize(16).ok()?; Some(()) }",
        "fn f(r: &mut R) -> Option<()> { r.try_grow(16).ok() }",
        "fn f(r: &mut R) { if let Some(()) = r.try_grow(16).ok() { work(); } }",
        "fn f(r: &mut R) { if r.try_grow(16).ok().is_some() { work(); } }",
        "fn f(r: &mut R) { if r.try_grow(16).is_ok() { work(); } }",
        "fn f(r: &mut R) { if let Err(e) = r.try_resize(16) { handle(e); } }",
        "fn f(r: &mut R) { r.try_grow(16).unwrap_or_else(|e| handle(e)); }",
        "fn f(r: &mut R) -> bool { r.try_grow(16).map(|()| true).unwrap_or(false) }",
        "fn f(r: &mut R) -> Result<(), E> { let _ = r.try_grow(16)?; Ok(()) }",
        "fn f(r: &mut R) -> Result<(), E> { let _ = r.try_grow(16).map_err(wrap)?; Ok(()) }",
        "fn f(r: &mut R) -> Result<(), E> { let _ = r.try_resize(16).or_else(|_| spill())?; Ok(()) }",
        "fn f(r: &mut R) { let _ = r.try_grow(16).unwrap_or_else(|e| handle(e)); }",
        "fn f(r: &mut R) -> Result<(), E> { let _ = arbiter.retry(|| r.try_resize(16), check)?; Ok(()) }",
        "fn f(r: &mut R) { let _ = helper(r.try_grow(16)); }",
        "fn f(r: &mut R) { let _ = |x: usize| r.try_grow(x); }",
        "fn f(r: &mut R) { let _ = { if r.try_grow(16).is_ok() { work(); } 42 }; }",
        "fn f(r: &mut R) { let _ = if r.try_grow(16).is_ok() { 1 } else { 2 }; }",
        "fn f(r: &mut R) { let _ = if let Err(e) = r.try_grow(16) { handle(e); }; }",
        "fn f(r: &mut R) { let _ = match r.try_resize(16) { Ok(()) => 1, Err(_) => 2 }; }",
        "fn f(r: &mut R) { r.shrink(16); r.clear(); }",
        "fn f() { let _ = stringify!(let _ = r.try_grow(16); r.try_resize(16).ok();); }",
        "// let _ = r.try_grow(16);\nconst S: &str = \"r.try_resize(0).ok()\";",
    ] {
        assert!(check_source(LIB, good).is_ok(), "{good}");
    }
}

#[test]
fn discarded_reservations_have_no_exceptions() {
    assert_eq!(DISCARDED_RESERVATION_ALLOWLIST, []);
    for path in [
        "crates/goose-exec/src/operators/hash_join/build.rs",
        "crates/goose-exec/src/operators/sort/merge.rs",
        "crates/goose-exec/src/primitives/pipeline.rs",
    ] {
        for call in ["let _ = r.try_resize(0);", "r.try_grow(1).ok();"] {
            let source = format!("\nfn f(r: &mut R) {{ {call} }}");
            let error = check_source(path, &source).unwrap_err();
            assert!(error.starts_with(&format!("{path}:2: ")), "{error}");
            assert!(error.contains("(0 reviewed in this file"), "{error}");
        }
    }
}

#[test]
fn ratchets_reject_added_removed_and_stale_sites() {
    fn ratchet<'a>(allowlist: &'a [(&'a str, usize)]) -> Ratchet<'a> {
        Ratchet {
            name: "LIST",
            allowlist,
            calls: "sleep",
            rule: "do not sleep",
        }
    }
    let path = "crates/goose-exec/tests/a.rs";
    let source = "a\nb\nc";
    let two = [(path, 2)];
    let check = |sites: &[usize]| ratchet(&two).check_sites(path, source, sites);
    assert_eq!(check(&[0, 2]), Ok(()));
    let error = check(&[0, 2, 4]).unwrap_err();
    assert!(
        error.starts_with(&format!("{path}:3: do not sleep (2 reviewed")),
        "{error}"
    );
    let error = check(&[0]).unwrap_err();
    assert!(
        error.ends_with(&format!("lower the entry to (\"{path}\", 1)")),
        "{error}"
    );
    let error = check(&[]).unwrap_err();
    assert!(error.ends_with("remove the entry"), "{error}");
    assert!(ratchet(&[]).check_sites(path, source, &[0]).is_err());

    let checked = BTreeSet::from([path]);
    assert_eq!(ratchet(&two).check_entries(&checked), Ok(()));
    for stale in [("crates/goose-exec/tests/gone.rs", 1), (path, 0)] {
        let error = ratchet(&[stale]).check_entries(&checked).unwrap_err();
        assert!(error.starts_with(&format!("{}: LIST", stale.0)), "{error}");
    }
}

#[test]
fn spill_isolation_blocks_bypass_and_enforces_exact_allowlist() {
    for path in [
        "crates/goose-io/src/exchange_spill/spill/codec.rs",
        "crates/goose-io/src/exchange_spill/spill/object.rs",
        "crates/goose-exec/src/memory_pool/spill_arbiter.rs",
    ] {
        for bad in [
            "fn f(b: &ContainerMemory) { let _ = b.try_reserve(64, \"spill\"); }",
            "fn f(b: &ContainerMemory) { let _ = ContainerMemory::try_reserve(b, 64, \"spill\"); }",
            "fn f(b: &ContainerMemory) { let _ = b.try_reserve_spill_workspace(64, \"spill\"); }",
            "static METERED_ENCODE_LOCK: () = ();",
            "fn f(b: Option<ContainerMemory>) { let _ = IoMemoryCharge::new(b); }",
        ] {
            assert!(
                check_spill_isolation(path, bad, &production_tokens(bad)).is_err(),
                "{path}: expected rejection for `{bad}`"
            );
        }

        for good in [
            "fn f(ws: &Arc<SpillWorkspace>) { let _ = ws.acquire_permit(64, \"encode\"); }",
            "fn f(ws: Option<Arc<SpillWorkspace>>) { let _ = SpillWriterCharge::new(ws); }",
            "fn f(x: &Budget) { let _ = x.try_reserve_staging(64, 1); let _ = x.try_reserve_quota(64); }",
            "// b.try_reserve(64, \"x\"); METERED_ENCODE_LOCK\nconst DOC: &str = \"try_reserve_spill_workspace\";",
        ] {
            assert!(
                check_spill_isolation(path, good, &production_tokens(good)).is_ok(),
                "{path}: expected allow for `{good}`"
            );
        }
    }

    let spill_rs = "crates/goose-io/src/exchange_spill/spill.rs";
    let two_charges = "fn f(b: Option<ContainerMemory>) { let _ = IoMemoryCharge::new(b.clone()); let _ = IoMemoryCharge::new(b); }";
    assert!(check_spill_isolation(spill_rs, two_charges, &production_tokens(two_charges)).is_ok());
    let three_charges = format!(
        "{two_charges} fn g(b: Option<ContainerMemory>) {{ let _ = IoMemoryCharge::new(b); }}"
    );
    assert!(
        check_spill_isolation(spill_rs, &three_charges, &production_tokens(&three_charges))
            .is_err()
    );
    let one_charge = "fn f(b: Option<ContainerMemory>) { let _ = IoMemoryCharge::new(b); }";
    assert!(check_spill_isolation(spill_rs, one_charge, &production_tokens(one_charge)).is_err());

    let checked: BTreeSet<_> = [spill_rs].into_iter().collect();
    assert!(SPILL_DATA_POOL_CHARGES.check_entries(&checked).is_ok());

    let custom_other = Ratchet {
        allowlist: &[("crates/goose-io/src/other.rs", 1)],
        ..SPILL_DATA_POOL_CHARGES
    };
    assert!(custom_other.check_entries(&checked).is_err());

    let custom_zero = Ratchet {
        allowlist: &[(spill_rs, 0)],
        ..SPILL_DATA_POOL_CHARGES
    };
    assert!(custom_zero.check_entries(&checked).is_err());
}

#[test]
fn spill_isolation_resolves_aliased_charges() {
    let path = "crates/goose-io/src/exchange_spill/spill/codec.rs";
    for source in [
        "use crate::local_io::IoMemoryCharge as Alias; fn f() { Alias::new(b); }",
        "use crate::{IoMemoryCharge as A}; use A as B; fn f() { B::new(b); }",
    ] {
        assert!(
            check_source(path, source)
                .unwrap_err()
                .contains("IoMemoryCharge::new")
        );
    }
    assert!(check_source(path, "use crate::Other as Alias; fn f() { Alias::new(b); }").is_ok());
}
