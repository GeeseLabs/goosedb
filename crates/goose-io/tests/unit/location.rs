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

use goose_io::test_utils::location::parquet_member;

#[test]
fn flat_parquet_ownership_requires_a_complete_generated_part_name() {
    let run = goose_io::new_run_id();
    for suffix in ["w0-d0-00000", "w12-d34-100000", "00000"] {
        assert!(parquet_member(&format!("part-{run}-{suffix}.parquet")));
    }
    for stem in [
        "data-orders",
        "part-customers",
        "0000notes",
        "part-custom-w0-d0-00000",
        "part-ff-ff-2-w0-d0-0",
        "part-ff-ff-2-wx-d0-00000",
        "part-ff-ff-2-w0-d0-00000-extra",
        "part-ff-ff-2-00001",
    ] {
        assert!(!parquet_member(&format!("{stem}.parquet")), "{stem}");
    }
    for name in [
        ".archive=1/orders.parquet",
        "__HIVE_DEFAULT_PARTITION__=1/orders.parquet",
        "bucket=/.private.parquet",
        "bucket=/_private.parquet",
    ] {
        assert!(!parquet_member(name));
    }
    assert!(parquet_member("_archive=1/orders.parquet"));
    assert!(parquet_member("_dt=2026-01-01/part-0.parquet"));
    assert!(parquet_member("bucket=foo.goose/part.parquet"));
    assert!(!parquet_member("bucket=/db.goose.tmp.parquet"));
}
