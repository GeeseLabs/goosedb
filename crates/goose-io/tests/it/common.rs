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

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;
pub use goose_test_utils::fixtures::TestDir;
use goose_vector::RowVector;
use goose_vector::Vector;

pub fn sample_batch(
    start_id: i64,
    count: usize,
    ship_date: &str,
    nullable: bool,
) -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Float64, nullable),
        Field::new("flag", DataType::Utf8, nullable),
        Field::new("shipdate", DataType::Date32, false),
        Field::new("active", DataType::Boolean, false),
    ]);
    let day = parse_date32(ship_date).unwrap();
    let ids: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Int64(start_id + i as i64))
        .collect();
    let prices: Vec<ScalarValue> = (0..count)
        .map(|i| {
            if nullable && i % 5 == 0 {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64((start_id + i as i64) as f64 * 1.5)
            }
        })
        .collect();
    let flags: Vec<ScalarValue> = (0..count)
        .map(|i| {
            if nullable && i % 7 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else if i % 2 == 0 {
                ScalarValue::Utf8("A".into())
            } else {
                ScalarValue::Utf8("long_flag_string_value".into())
            }
        })
        .collect();
    let dates: Vec<ScalarValue> = vec![ScalarValue::Date32(day); count];
    let actives: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Boolean(i % 2 == 0))
        .collect();

    let cols = vec![
        Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
        Vector::from_scalars(&DataType::Float64, &prices).unwrap(),
        Vector::from_scalars(&DataType::Utf8, &flags).unwrap(),
        Vector::from_scalars(&DataType::Date32, &dates).unwrap(),
        Vector::from_scalars(&DataType::Boolean, &actives).unwrap(),
    ];
    let batch = RowVector::new(Arc::new(schema.clone()), cols).unwrap();
    (schema, batch)
}
