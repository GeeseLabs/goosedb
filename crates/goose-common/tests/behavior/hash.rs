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

use std::hash::BuildHasher;

use goose_common::hash::*;

#[test]
fn worker_keys_match_the_xxh3_reference_bytes() {
    assert_eq!(hash_bytes(b""), 0x2d06_8005_38d3_94c2);
    assert_eq!(hash_bytes(b"abc"), 0x78af_5f94_892f_3950);
    assert_eq!(hash_u64(42), 0xd5a6_f8c8_38df_27c8);
    assert_eq!(hash_u64(u64::MAX), 0x5111_c7e4_7d78_4413);
}

#[test]
fn simulated_tables_hash_by_seed_and_keep_their_hasher() {
    use goose_common::GlobalContext;
    use goose_common::runtime::SimRuntime;

    let digest = |seed: u64| {
        let context = GlobalContext::isolated()
            .simulation(SimRuntime::from_seed(seed))
            .build();
        let state = TableHashState::for_host(&context);
        let mut table = TableSet::with_hasher(state);
        table.extend(0..64_u64);
        let order: Vec<_> = table.iter().copied().collect();
        // Default TableHashState stays deterministic and ignores ambient thread-local simulation.
        {
            let _entered = context.enter();
            assert_eq!(
                TableHashState::default().hash_one(42_u64),
                TableHashBuilder.hash_one(42_u64)
            );
        }
        (state.hash_one(42_u64), order, table)
    };
    let (first, order, table) = digest(9);
    let (second, replay, _) = digest(9);
    assert_eq!(first, second);
    assert_eq!(order, replay);
    assert_ne!(first, digest(10).0);
    // The table was built for the simulation host and is probed outside it.
    assert!((0..64).all(|key| table.contains(&key)));
    assert_eq!(table.iter().copied().collect::<Vec<_>>(), order);
    assert_eq!(
        TableHashState::default().hash_one(42_u64),
        TableHashState::with_seed(0).hash_one(42_u64)
    );
    assert_eq!(
        TableHashState::default().hash_one(42_u64),
        TableHashBuilder.hash_one(42_u64)
    );
}

#[test]
fn unit_builder_maps_keep_their_keys_across_context_boundaries() {
    use std::collections::HashMap;

    use goose_common::GlobalContext;
    use goose_common::runtime::SimRuntime;

    let simulated = |seed: u64| {
        GlobalContext::isolated()
            .simulation(SimRuntime::from_seed(seed))
            .build()
    };
    let fingerprint = TableHashBuilder.hash_one("token");
    let mut outside: HashMap<u64, u64, TableHashBuilder> = HashMap::default();
    outside.extend((0..256).map(|key| (key, key * 2)));
    let inside = {
        let context = simulated(9);
        let _entered = context.enter();
        // Built outside, probed inside two different runtimes.
        assert!((0..256).all(|key| outside.get(&key) == Some(&(key * 2))));
        assert_eq!(TableHashBuilder.hash_one("token"), fingerprint);
        let mut inside: HashMap<u64, u64, TableHashBuilder> = HashMap::default();
        inside.extend((0..256).map(|key| (key, key + 1)));
        inside
    };
    {
        let context = simulated(10);
        let _entered = context.enter();
        assert!((0..256).all(|key| inside.get(&key) == Some(&(key + 1))));
        assert_eq!(TableHashBuilder.hash_one("token"), fingerprint);
    }
    // Built inside a runtime, probed outside after it ended.
    assert!((0..256).all(|key| inside.get(&key) == Some(&(key + 1))));
    assert_eq!(TableHashBuilder.hash_one("token"), fingerprint);
}
