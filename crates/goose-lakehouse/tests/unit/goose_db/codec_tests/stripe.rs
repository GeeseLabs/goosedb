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

mod tests {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_lakehouse::test_utils::goose_db::codec::EncodeThreads;
    use goose_lakehouse::test_utils::goose_db::codec::column_type_compatible;

    #[test]
    fn concurrent_stripe_writers_share_one_encoder_budget() {
        const BUDGET: usize = 8;
        const WRITERS: usize = 16;
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let held = Barrier::new(WRITERS);
        let counts = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..WRITERS)
                .map(|_| {
                    scope.spawn(|| {
                        let threads = EncodeThreads::acquire(&active, BUDGET, 3);
                        peak.fetch_max(active.load(Ordering::Acquire), Ordering::AcqRel);
                        // Every writer holds its threads at once.
                        held.wait();
                        threads.count()
                    })
                })
                .collect();
            writers
                .into_iter()
                .map(|writer| writer.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert!(peak.load(Ordering::Acquire) <= BUDGET);
        // Two writers get three threads, a third gets the remaining two, and the rest encode
        // on their own threads.
        let mut counts = counts;
        counts.sort_unstable();
        assert_eq!(counts[WRITERS - 3..], [2, 3, 3]);
        assert!(counts[..WRITERS - 3].iter().all(|&count| count == 0));
        assert_eq!(active.load(Ordering::Acquire), 0);

        // A lone writer gets every thread it wants, and a panic returns them.
        let lone = EncodeThreads::acquire(&active, BUDGET, BUDGET);
        assert_eq!(lone.count(), BUDGET);
        assert_eq!(EncodeThreads::acquire(&active, BUDGET, BUDGET).count(), 0);
        drop(lone);
        let unwound = std::panic::catch_unwind(|| {
            let _threads = EncodeThreads::acquire(&active, BUDGET, BUDGET);
            panic!("encode failed");
        });
        assert!(unwound.is_err());
        assert_eq!(active.load(Ordering::Acquire), 0);
    }

    #[test]
    fn column_type_compatible_allows_narrow_decimal_and_nullable_null() {
        use goose_ir::DataType;
        use goose_ir::Field;

        let dec18 = Field::new("d18", DataType::Decimal(18, 2), false);
        let dec19 = Field::new("d19", DataType::Decimal(19, 2), false);
        let opt_i64 = Field::new("opt", DataType::Int64, true);
        let req_i64 = Field::new("req", DataType::Int64, false);

        assert!(column_type_compatible(&DataType::Int64, &dec18));
        assert!(!column_type_compatible(&DataType::Int64, &dec19));
        assert!(column_type_compatible(&DataType::Null, &opt_i64));
        assert!(!column_type_compatible(&DataType::Null, &req_i64));
        assert!(column_type_compatible(&DataType::Int64, &req_i64));
        assert!(!column_type_compatible(&DataType::Utf8, &req_i64));
    }
}
