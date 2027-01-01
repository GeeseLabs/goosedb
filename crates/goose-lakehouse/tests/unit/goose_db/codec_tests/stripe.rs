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
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_lakehouse::test_utils::goose_db::codec::column_type_compatible;

    #[test]
    fn host_parallel_scope_caps_workers_and_runs_serially_under_simulation() {
        let host = goose_ir::GlobalContext::builder_from_host()
            .parallelism(2)
            .build();
        let called = AtomicUsize::new(0);
        host.run_parallel_scoped(8, &|_| {
            called.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(called.load(Ordering::Relaxed), 2);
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
