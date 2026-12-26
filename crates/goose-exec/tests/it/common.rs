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

use std::collections::HashMap;
use std::sync::Arc;

use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
pub use goose_test_utils::fixtures::TestDir;

pub use crate::rows::make_batch;

pub fn make_test_catalog() -> HashMap<String, Arc<dyn TableSource>> {
    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();

    let l_schema = Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_qty", DataType::Float64, false),
        Field::new("l_flag", DataType::Utf8, false),
    ]);
    let n = 10_000usize;
    let ok: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Int64((i % 50) as i64))
        .collect();
    let qty: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Float64((i % 10 + 1) as f64))
        .collect();
    let flg: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(["A", "N", "R"][i % 3].into()))
        .collect();
    let l_batch = make_batch(&l_schema, vec![ok, qty, flg]);
    cat.insert(
        "lineitem".into(),
        Arc::new(MemoryTableSource::new("lineitem", l_schema, vec![l_batch])),
    );

    let o_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_seg", DataType::Utf8, false),
    ]);
    let o_ok: Vec<ScalarValue> = (0..60).map(ScalarValue::Int64).collect();
    let o_seg: Vec<ScalarValue> = (0..60)
        .map(|i| {
            ScalarValue::Utf8(if i % 2 == 0 {
                "BUILDING".into()
            } else {
                "AUTO".into()
            })
        })
        .collect();
    let o_batch = make_batch(&o_schema, vec![o_ok, o_seg]);
    cat.insert(
        "orders".into(),
        Arc::new(MemoryTableSource::new("orders", o_schema, vec![o_batch])),
    );

    cat
}
