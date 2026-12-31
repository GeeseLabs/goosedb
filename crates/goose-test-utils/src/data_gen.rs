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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::days_from_civil;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::PartitionConfig;
use goose_lakehouse::PartitionTransform;
use goose_session::SessionContext;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;

use crate::TestUtilError;
use crate::fixtures::SplitMixRng as FastRng;
use crate::fixtures::date32_col;
use crate::fixtures::f64_col;
use crate::fixtures::i32_col;
use crate::fixtures::i64_col;
use crate::fixtures::str_col;

pub fn lineitem_schema() -> Schema {
    Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_partkey", DataType::Int64, false),
        Field::new("l_linenumber", DataType::Int32, false),
        Field::new("l_quantity", DataType::Float64, false),
        Field::new("l_extendedprice", DataType::Float64, false),
        Field::new("l_discount", DataType::Float64, false),
        Field::new("l_tax", DataType::Float64, false),
        Field::new("l_returnflag", DataType::Utf8, false),
        Field::new("l_linestatus", DataType::Utf8, false),
        Field::new("l_shipdate", DataType::Date32, false),
    ])
}

fn orders_schema() -> Schema {
    Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_custkey", DataType::Int64, false),
        Field::new("o_orderstatus", DataType::Utf8, false),
        Field::new("o_totalprice", DataType::Float64, false),
        Field::new("o_orderdate", DataType::Date32, false),
        Field::new("o_shippriority", DataType::Int32, false),
    ])
}

fn customer_schema() -> Schema {
    Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_name", DataType::Utf8, false),
        Field::new("c_mktsegment", DataType::Utf8, false),
    ])
}

/// Generates deterministic TPC-H `lineitem` ordered by ship_year (1992..=1998)
/// so Parquet row groups and Iceberg `year(l_shipdate)` partitions demonstrate real pruning.
fn generate_lineitem_batches(total_rows: usize, batch_rows: usize) -> Vec<RowVector> {
    let schema = Arc::new(lineitem_schema());
    let num_orders = (total_rows / 4).max(100) as i64;
    let mut rng = FastRng::new(42);
    let mut batches = Vec::new();
    let mut produced = 0usize;

    let flags = ["A", "N", "R"];
    let statuses = ["O", "F"];
    let years = [1992_i32, 1993, 1994, 1995, 1996, 1997, 1998];

    while produced < total_rows {
        let len = (total_rows - produced).min(batch_rows);
        let mut c_ok = MutableBuffer::<i64>::with_capacity(len);
        let mut c_pk = MutableBuffer::<i64>::with_capacity(len);
        let mut c_ln = MutableBuffer::<i32>::with_capacity(len);
        let mut c_qty = MutableBuffer::<f64>::with_capacity(len);
        let mut c_ep = MutableBuffer::<f64>::with_capacity(len);
        let mut c_disc = MutableBuffer::<f64>::with_capacity(len);
        let mut c_tax = MutableBuffer::<f64>::with_capacity(len);
        let mut c_rf = StringViewBuilder::with_capacity(len);
        let mut c_ls = StringViewBuilder::with_capacity(len);
        let mut c_sd = MutableBuffer::<i32>::with_capacity(len);

        for i in 0..len {
            let global_i = produced + i;
            // Partition rows evenly across 1992..=1998 in chronological blocks for pruning
            let year_idx = (global_i * years.len()) / total_rows.max(1);
            let year = years[year_idx.min(years.len() - 1)];
            let month = (rng.gen_range(1, 13)) as u32;
            let day = (rng.gen_range(1, 29)) as u32;
            let ship_days = days_from_civil(year, month, day);

            let ok = (global_i as i64) % num_orders + 1;
            let pk = (rng.gen_range(1, 20_001)) as i64;
            let ln = ((global_i % 7) + 1) as i32;
            let qty = rng.gen_range(1, 51) as f64;
            let ep = qty * (100.0 + (pk % 900) as f64);
            let disc = (rng.gen_range(0, 11) as f64) * 0.01;
            let tax = (rng.gen_range(0, 9) as f64) * 0.01;
            let rf = flags[(rng.next_u64() as usize) % flags.len()];
            let ls = statuses[usize::from(year < 1996)];

            c_ok.push(ok);
            c_pk.push(pk);
            c_ln.push(ln);
            c_qty.push(qty);
            c_ep.push(ep);
            c_disc.push(disc);
            c_tax.push(tax);
            c_rf.append_str(rf);
            c_ls.append_str(ls);
            c_sd.push(ship_days);
        }

        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                i64_col(c_ok),
                i64_col(c_pk),
                i32_col(c_ln),
                f64_col(c_qty),
                f64_col(c_ep),
                f64_col(c_disc),
                f64_col(c_tax),
                str_col(c_rf),
                str_col(c_ls),
                date32_col(c_sd),
            ],
            len,
        )
        .unwrap();
        batches.push(batch);
        produced += len;
    }
    batches
}

fn generate_orders_batches(num_orders: usize, num_customers: usize) -> Vec<RowVector> {
    let schema = Arc::new(orders_schema());
    let mut rng = FastRng::new(1337);
    let mut c_ok = MutableBuffer::<i64>::with_capacity(num_orders);
    let mut c_ck = MutableBuffer::<i64>::with_capacity(num_orders);
    let mut c_os = StringViewBuilder::with_capacity(num_orders);
    let mut c_tp = MutableBuffer::<f64>::with_capacity(num_orders);
    let mut c_od = MutableBuffer::<i32>::with_capacity(num_orders);
    let mut c_sp = MutableBuffer::<i32>::with_capacity(num_orders);

    let statuses = ["O", "F", "P"];
    for i in 0..num_orders {
        let ok = (i + 1) as i64;
        let ck = (rng.gen_range(1, (num_customers.max(1) + 1) as u64)) as i64;
        let st = statuses[i % statuses.len()];
        let tp = (rng.gen_range(1000, 500_000) as f64) * 0.5;
        let year = 1992 + ((i * 7) / num_orders.max(1)) as i32;
        let month = (rng.gen_range(1, 13)) as u32;
        let day = (rng.gen_range(1, 29)) as u32;
        let od = days_from_civil(year.min(1998), month, day);
        let sp = (i % 4) as i32;

        c_ok.push(ok);
        c_ck.push(ck);
        c_os.append_str(st);
        c_tp.push(tp);
        c_od.push(od);
        c_sp.push(sp);
    }

    vec![
        RowVector::new_with_rows(
            schema,
            vec![
                i64_col(c_ok),
                i64_col(c_ck),
                str_col(c_os),
                f64_col(c_tp),
                date32_col(c_od),
                i32_col(c_sp),
            ],
            num_orders,
        )
        .unwrap(),
    ]
}

fn generate_customer_batches(num_customers: usize) -> Vec<RowVector> {
    let schema = Arc::new(customer_schema());
    let mut c_ck = MutableBuffer::<i64>::with_capacity(num_customers);
    let mut c_name = StringViewBuilder::with_capacity(num_customers);
    let mut c_seg = StringViewBuilder::with_capacity(num_customers);
    let segs = [
        "AUTOMOBILE",
        "BUILDING",
        "FURNITURE",
        "HOUSEHOLD",
        "MACHINERY",
    ];

    for i in 0..num_customers {
        c_ck.push((i + 1) as i64);
        c_name.append_str(&format!("Customer#{:09}", i + 1));
        c_seg.append_str(segs[i % segs.len()]);
    }

    vec![
        RowVector::new_with_rows(
            schema,
            vec![i64_col(c_ck), str_col(c_name), str_col(c_seg)],
            num_customers,
        )
        .unwrap(),
    ]
}

pub struct TpchPaths {
    pub lineitem_parquet: PathBuf,
    pub orders_parquet: PathBuf,
    pub customer_parquet: PathBuf,
    pub lineitem_iceberg: PathBuf,
    pub orders_iceberg: PathBuf,
    pub customer_iceberg: PathBuf,
}

pub fn write_tpch_parquet_and_iceberg(
    base_dir: &Path,
    lineitem_rows: usize,
    row_group_size: usize,
) -> exn::Result<TpchPaths, TestUtilError> {
    let num_orders = (lineitem_rows / 4).max(100);
    let num_customers = (num_orders / 5).max(20);

    let l_batches = generate_lineitem_batches(lineitem_rows, row_group_size.max(65_536));
    let o_batches = generate_orders_batches(num_orders, num_customers);
    let c_batches = generate_customer_batches(num_customers);

    let pq_dir = base_dir.join("parquet");
    let l_pq = pq_dir.join("lineitem.parquet");
    let o_pq = pq_dir.join("orders.parquet");
    let c_pq = pq_dir.join("customer.parquet");
    write_parquet_file(&l_pq, &lineitem_schema(), &l_batches, row_group_size)
        .map_err(TestUtilError::from_io)?;
    write_parquet_file(&o_pq, &orders_schema(), &o_batches, row_group_size)
        .map_err(TestUtilError::from_io)?;
    write_parquet_file(&c_pq, &customer_schema(), &c_batches, row_group_size)
        .map_err(TestUtilError::from_io)?;

    let ice_dir = base_dir.join("iceberg");
    let l_ice = ice_dir.join("lineitem");
    let o_ice = ice_dir.join("orders");
    let c_ice = ice_dir.join("customer");
    IcebergTableWriter::write_table(
        &l_ice,
        &lineitem_schema(),
        &l_batches,
        Some(PartitionConfig {
            source_col: "l_shipdate".into(),
            partition_field_name: "ship_year".into(),
            transform: PartitionTransform::Year,
        }),
        row_group_size,
        &[],
    )
    .map_err(TestUtilError::from_io)?;
    IcebergTableWriter::write_table(
        &o_ice,
        &orders_schema(),
        &o_batches,
        None,
        row_group_size,
        &[],
    )
    .map_err(TestUtilError::from_io)?;
    IcebergTableWriter::write_table(
        &c_ice,
        &customer_schema(),
        &c_batches,
        None,
        row_group_size,
        &[],
    )
    .map_err(TestUtilError::from_io)?;

    Ok(TpchPaths {
        lineitem_parquet: l_pq,
        orders_parquet: o_pq,
        customer_parquet: c_pq,
        lineitem_iceberg: l_ice,
        orders_iceberg: o_ice,
        customer_iceberg: c_ice,
    })
}

pub fn register_tpch_memory(ctx: &mut SessionContext, lineitem_rows: usize) {
    let num_orders = (lineitem_rows / 4).max(100);
    let num_customers = (num_orders / 5).max(20);
    ctx.register_memory(
        "lineitem",
        lineitem_schema(),
        generate_lineitem_batches(lineitem_rows, 8192),
    );
    ctx.register_memory(
        "orders",
        orders_schema(),
        generate_orders_batches(num_orders, num_customers),
    );
    ctx.register_memory(
        "customer",
        customer_schema(),
        generate_customer_batches(num_customers),
    );
}
