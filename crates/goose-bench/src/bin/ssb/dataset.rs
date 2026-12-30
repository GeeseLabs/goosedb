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

use std::ops::Range;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_bench::BenchError;
use goose_bench::ssb::SSB_TABLES;
use goose_bench::ssb::SsbPaths;
use goose_bench::ssb::discover_ssb_table;
use goose_bench::ssb::shard_row_range;
use goose_io::ParquetTableSource;
use goose_io::StreamingParquetWriter;
use goose_io::TableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::civil_from_days;
use goose_ir::days_from_civil;
use goose_test_utils::fixtures::SplitMixRng as FastRng;
use goose_test_utils::fixtures::i32_col;
use goose_test_utils::fixtures::i64_col;
use goose_test_utils::fixtures::str_col;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;

const REGIONS_NATIONS: [(&str, [&str; 5]); 5] = [
    (
        "AFRICA",
        ["ALGERIA", "ETHIOPIA", "KENYA", "MOROCCO", "MOZAMBIQUE"],
    ),
    (
        "AMERICA",
        ["ARGENTINA", "BRAZIL", "CANADA", "PERU", "UNITED STATES"],
    ),
    ("ASIA", ["CHINA", "INDIA", "INDONESIA", "JAPAN", "VIETNAM"]),
    (
        "EUROPE",
        ["FRANCE", "GERMANY", "ROMANIA", "RUSSIA", "UNITED KINGDOM"],
    ),
    (
        "MIDDLE EAST",
        ["EGYPT", "IRAN", "IRAQ", "JORDAN", "SAUDI ARABIA"],
    ),
];

const MONTHS_FULL: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

const MONTHS_SHORT: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

const WEEKDAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

const COLORS: [&str; 10] = [
    "almond",
    "antique",
    "aquamarine",
    "azure",
    "beige",
    "bisque",
    "black",
    "blanched",
    "blue",
    "blush",
];

const TYPES: [&str; 6] = [
    "STANDARD ANODIZED TIN",
    "SMALL PLATED COPPER",
    "MEDIUM BURNISHED STEEL",
    "LARGE POLISHED BRASS",
    "ECONOMY BRUSHED NICKEL",
    "PROMO POLISHED STEEL",
];

const CONTAINERS: [&str; 8] = [
    "SM CASE", "SM BOX", "SM PACK", "SM PKG", "LG CASE", "LG BOX", "LG PACK", "MED BAG",
];

const PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];

const SHIPMODES: [&str; 7] = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"];
const MKTSEGMENTS: [&str; 5] = [
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "MACHINERY",
    "HOUSEHOLD",
];

fn format_city(nation: &str, digit: usize) -> String {
    let prefix = &nation[..nation.len().min(9)];
    format!("{prefix:<9}{digit}")
}

fn ddate_schema() -> Schema {
    Schema::new(vec![
        Field::new("d_datekey", DataType::Int32, false),
        Field::new("d_date", DataType::Utf8, false),
        Field::new("d_dayofweek", DataType::Utf8, false),
        Field::new("d_month", DataType::Utf8, false),
        Field::new("d_year", DataType::Int32, false),
        Field::new("d_yearmonthnum", DataType::Int32, false),
        Field::new("d_yearmonth", DataType::Utf8, false),
        Field::new("d_daynuminmonth", DataType::Int32, false),
        Field::new("d_daynuminyear", DataType::Int32, false),
        Field::new("d_monthnuminyear", DataType::Int32, false),
        Field::new("d_weeknuminyear", DataType::Int32, false),
        Field::new("d_sellingseason", DataType::Utf8, false),
        Field::new("d_lastdayinweekfl", DataType::Int32, false),
        Field::new("d_lastdayinmonthfl", DataType::Int32, false),
        Field::new("d_holidayfl", DataType::Int32, false),
        Field::new("d_weekdayfl", DataType::Int32, false),
    ])
}

fn customer_schema() -> Schema {
    Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_name", DataType::Utf8, false),
        Field::new("c_address", DataType::Utf8, false),
        Field::new("c_city", DataType::Utf8, false),
        Field::new("c_nation", DataType::Utf8, false),
        Field::new("c_region", DataType::Utf8, false),
        Field::new("c_phone", DataType::Utf8, false),
        Field::new("c_mktsegment", DataType::Utf8, false),
    ])
}

fn supplier_schema() -> Schema {
    Schema::new(vec![
        Field::new("s_suppkey", DataType::Int64, false),
        Field::new("s_name", DataType::Utf8, false),
        Field::new("s_address", DataType::Utf8, false),
        Field::new("s_city", DataType::Utf8, false),
        Field::new("s_nation", DataType::Utf8, false),
        Field::new("s_region", DataType::Utf8, false),
        Field::new("s_phone", DataType::Utf8, false),
    ])
}

fn part_schema() -> Schema {
    Schema::new(vec![
        Field::new("p_partkey", DataType::Int64, false),
        Field::new("p_name", DataType::Utf8, false),
        Field::new("p_mfgr", DataType::Utf8, false),
        Field::new("p_category", DataType::Utf8, false),
        Field::new("p_brand1", DataType::Utf8, false),
        Field::new("p_color", DataType::Utf8, false),
        Field::new("p_type", DataType::Utf8, false),
        Field::new("p_size", DataType::Int32, false),
        Field::new("p_container", DataType::Utf8, false),
    ])
}

fn lineorder_schema() -> Schema {
    Schema::new(vec![
        Field::new("lo_orderkey", DataType::Int64, false),
        Field::new("lo_linenumber", DataType::Int32, false),
        Field::new("lo_custkey", DataType::Int64, false),
        Field::new("lo_partkey", DataType::Int64, false),
        Field::new("lo_suppkey", DataType::Int64, false),
        Field::new("lo_orderdate", DataType::Int32, false),
        Field::new("lo_orderpriority", DataType::Utf8, false),
        Field::new("lo_shippriority", DataType::Int32, false),
        Field::new("lo_quantity", DataType::Int64, false),
        Field::new("lo_extendedprice", DataType::Int64, false),
        Field::new("lo_ordtotalprice", DataType::Int64, false),
        Field::new("lo_discount", DataType::Int64, false),
        Field::new("lo_revenue", DataType::Int64, false),
        Field::new("lo_supplycost", DataType::Int64, false),
        Field::new("lo_tax", DataType::Int64, false),
        Field::new("lo_commitdate", DataType::Int32, false),
        Field::new("lo_shipmode", DataType::Utf8, false),
    ])
}

type DaysByYear = [Vec<(i32, usize)>; 7];

fn generate_ddate() -> (RowVector, DaysByYear, Vec<i32>) {
    let start_day = days_from_civil(1992, 1, 1);
    let end_day = days_from_civil(1998, 12, 31);
    let total = (end_day - start_day + 1) as usize;

    let mut d_datekey = MutableBuffer::<i32>::with_capacity(total);
    let mut d_date = StringViewBuilder::with_capacity(total);
    let mut d_dayofweek = StringViewBuilder::with_capacity(total);
    let mut d_month = StringViewBuilder::with_capacity(total);
    let mut d_year = MutableBuffer::<i32>::with_capacity(total);
    let mut d_yearmonthnum = MutableBuffer::<i32>::with_capacity(total);
    let mut d_yearmonth = StringViewBuilder::with_capacity(total);
    let mut d_daynuminmonth = MutableBuffer::<i32>::with_capacity(total);
    let mut d_daynuminyear = MutableBuffer::<i32>::with_capacity(total);
    let mut d_monthnuminyear = MutableBuffer::<i32>::with_capacity(total);
    let mut d_weeknuminyear = MutableBuffer::<i32>::with_capacity(total);
    let mut d_sellingseason = StringViewBuilder::with_capacity(total);
    let mut d_lastdayinweekfl = MutableBuffer::<i32>::with_capacity(total);
    let mut d_lastdayinmonthfl = MutableBuffer::<i32>::with_capacity(total);
    let mut d_holidayfl = MutableBuffer::<i32>::with_capacity(total);
    let mut d_weekdayfl = MutableBuffer::<i32>::with_capacity(total);

    let mut days_by_year: DaysByYear = Default::default();
    let mut all_datekeys = Vec::with_capacity(total);

    for d in start_day..=end_day {
        let (year, month, day) = civil_from_days(d);
        let year_start = days_from_civil(year, 1, 1);
        let doy = d - year_start + 1;
        let week = (doy - 1) / 7 + 1;
        let dow_idx = (d + 4).rem_euclid(7) as usize; // 1970-01-01 is Thursday (4)
        let datekey = year * 10000 + (month as i32) * 100 + (day as i32);
        let ym_num = year * 100 + (month as i32);

        let month_full = MONTHS_FULL[(month - 1) as usize];
        let month_short = MONTHS_SHORT[(month - 1) as usize];
        let season = match month {
            12 | 1 | 2 => "Winter",
            3..=5 => "Spring",
            6..=8 => "Summer",
            _ => "Fall",
        };
        let (next_y, next_m, _) = civil_from_days(d + 1);
        let last_in_month = i32::from(next_m != month || next_y != year);
        let last_in_week = i32::from(dow_idx == 6);
        let weekday_fl = i32::from((1..=5).contains(&dow_idx));
        let holiday_fl = i32::from((month == 1 && day == 1) || (month == 12 && day == 25));

        d_datekey.push(datekey);
        d_date.append_str(&format!("{month_full} {day}, {year}"));
        d_dayofweek.append_str(WEEKDAYS[dow_idx]);
        d_month.append_str(month_full);
        d_year.push(year);
        d_yearmonthnum.push(ym_num);
        d_yearmonth.append_str(&format!("{month_short}{year}"));
        d_daynuminmonth.push(day as i32);
        d_daynuminyear.push(doy);
        d_monthnuminyear.push(month as i32);
        d_weeknuminyear.push(week);
        d_sellingseason.append_str(season);
        d_lastdayinweekfl.push(last_in_week);
        d_lastdayinmonthfl.push(last_in_month);
        d_holidayfl.push(holiday_fl);
        d_weekdayfl.push(weekday_fl);

        let global_idx = all_datekeys.len();
        days_by_year[(year - 1992) as usize].push((datekey, global_idx));
        all_datekeys.push(datekey);
    }

    let rv = RowVector::new_with_rows(
        Arc::new(ddate_schema()),
        vec![
            i32_col(d_datekey),
            str_col(d_date),
            str_col(d_dayofweek),
            str_col(d_month),
            i32_col(d_year),
            i32_col(d_yearmonthnum),
            str_col(d_yearmonth),
            i32_col(d_daynuminmonth),
            i32_col(d_daynuminyear),
            i32_col(d_monthnuminyear),
            i32_col(d_weeknuminyear),
            str_col(d_sellingseason),
            i32_col(d_lastdayinweekfl),
            i32_col(d_lastdayinmonthfl),
            i32_col(d_holidayfl),
            i32_col(d_weekdayfl),
        ],
        total,
    )
    .expect("ddate batch");

    (rv, days_by_year, all_datekeys)
}

fn stream_customer_parquet_range(
    path: &Path,
    start_row: usize,
    end_row: usize,
    chunk_size: usize,
    rng_seed: u64,
) -> exn::Result<(), BenchError> {
    let schema = Arc::new(customer_schema());
    let mut writer =
        StreamingParquetWriter::new(path, &schema, chunk_size).map_err(BenchError::from_io)?;
    let mut rng = FastRng::new(rng_seed);
    let step = chunk_size.max(1);
    let mut start = start_row;

    while start < end_row {
        let len = (end_row - start).min(step);
        let mut c_custkey = MutableBuffer::<i64>::with_capacity(len);
        let mut c_name = StringViewBuilder::with_capacity(len);
        let mut c_address = StringViewBuilder::with_capacity(len);
        let mut c_city = StringViewBuilder::with_capacity(len);
        let mut c_nation = StringViewBuilder::with_capacity(len);
        let mut c_region = StringViewBuilder::with_capacity(len);
        let mut c_phone = StringViewBuilder::with_capacity(len);
        let mut c_mktsegment = StringViewBuilder::with_capacity(len);

        for offset in 0..len {
            let i = start + offset;
            let key = (i + 1) as i64;
            let city_slot = i % 250;
            let region_idx = city_slot / 50;
            let nation_idx = (city_slot / 10) % 5;
            let digit = city_slot % 10;
            let (region, nations) = REGIONS_NATIONS[region_idx];
            let nation = nations[nation_idx];
            let city = format_city(nation, digit);

            c_custkey.push(key);
            c_name.append_str(&format!("Customer#{key:09}"));
            c_address.append_str(&format!("Addr-{}", rng.next_u64() % 1_000_000));
            c_city.append_str(&city);
            c_nation.append_str(nation);
            c_region.append_str(region);
            c_phone.append_str(&format!(
                "{:02}-{:03}-{:03}-{:04}",
                10 + region_idx * 5 + nation_idx,
                rng.gen_range(100, 999),
                rng.gen_range(100, 999),
                rng.gen_range(1000, 9999)
            ));
            c_mktsegment.append_str(MKTSEGMENTS[i % MKTSEGMENTS.len()]);
        }

        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                i64_col(c_custkey),
                str_col(c_name),
                str_col(c_address),
                str_col(c_city),
                str_col(c_nation),
                str_col(c_region),
                str_col(c_phone),
                str_col(c_mktsegment),
            ],
            len,
        )
        .map_err(BenchError::from_vector)?;
        writer.write_batch(&batch).map_err(BenchError::from_io)?;
        start += len;
    }

    writer.finish().map_err(BenchError::from_io)
}

fn generate_supplier(total: usize) -> RowVector {
    let mut s_suppkey = MutableBuffer::<i64>::with_capacity(total);
    let mut s_name = StringViewBuilder::with_capacity(total);
    let mut s_address = StringViewBuilder::with_capacity(total);
    let mut s_city = StringViewBuilder::with_capacity(total);
    let mut s_nation = StringViewBuilder::with_capacity(total);
    let mut s_region = StringViewBuilder::with_capacity(total);
    let mut s_phone = StringViewBuilder::with_capacity(total);
    let mut rng = FastRng::new(202);

    for i in 0..total {
        let key = (i + 1) as i64;
        let city_slot = i % 250;
        let region_idx = city_slot / 50;
        let nation_idx = (city_slot / 10) % 5;
        let digit = city_slot % 10;
        let (region, nations) = REGIONS_NATIONS[region_idx];
        let nation = nations[nation_idx];
        let city = format_city(nation, digit);

        s_suppkey.push(key);
        s_name.append_str(&format!("Supplier#{key:09}"));
        s_address.append_str(&format!("SAddr-{}", rng.next_u64() % 1_000_000));
        s_city.append_str(&city);
        s_nation.append_str(nation);
        s_region.append_str(region);
        s_phone.append_str(&format!(
            "{:02}-{:03}-{:03}-{:04}",
            10 + region_idx * 5 + nation_idx,
            rng.gen_range(100, 999),
            rng.gen_range(100, 999),
            rng.gen_range(1000, 9999)
        ));
    }

    RowVector::new_with_rows(
        Arc::new(supplier_schema()),
        vec![
            i64_col(s_suppkey),
            str_col(s_name),
            str_col(s_address),
            str_col(s_city),
            str_col(s_nation),
            str_col(s_region),
            str_col(s_phone),
        ],
        total,
    )
    .expect("supplier batch")
}

fn stream_part_parquet_range(
    path: &Path,
    start_row: usize,
    end_row: usize,
    chunk_size: usize,
    rng_seed: u64,
) -> exn::Result<(), BenchError> {
    let schema = Arc::new(part_schema());
    let mut writer =
        StreamingParquetWriter::new(path, &schema, chunk_size).map_err(BenchError::from_io)?;
    let mut rng = FastRng::new(rng_seed);
    let step = chunk_size.max(1);
    let mut start = start_row;

    while start < end_row {
        let len = (end_row - start).min(step);
        let mut p_partkey = MutableBuffer::<i64>::with_capacity(len);
        let mut p_name = StringViewBuilder::with_capacity(len);
        let mut p_mfgr = StringViewBuilder::with_capacity(len);
        let mut p_category = StringViewBuilder::with_capacity(len);
        let mut p_brand1 = StringViewBuilder::with_capacity(len);
        let mut p_color = StringViewBuilder::with_capacity(len);
        let mut p_type = StringViewBuilder::with_capacity(len);
        let mut p_size = MutableBuffer::<i32>::with_capacity(len);
        let mut p_container = StringViewBuilder::with_capacity(len);

        for offset in 0..len {
            let i = start + offset;
            let key = (i + 1) as i64;
            let brand_slot = i % 1000;
            let m = (brand_slot / 200) + 1;
            let c = ((brand_slot / 40) % 5) + 1;
            let b = (brand_slot % 40) + 1;

            let color = COLORS[(rng.next_u64() as usize) % COLORS.len()];
            let ptype = TYPES[(rng.next_u64() as usize) % TYPES.len()];
            let container = CONTAINERS[(rng.next_u64() as usize) % CONTAINERS.len()];
            let size = (rng.gen_range(1, 51)) as i32;

            p_partkey.push(key);
            p_name.append_str(&format!("{color} {ptype}"));
            p_mfgr.append_str(&format!("MFGR#{m}"));
            p_category.append_str(&format!("MFGR#{m}{c}"));
            p_brand1.append_str(&format!("MFGR#{m}{c}{b}"));
            p_color.append_str(color);
            p_type.append_str(ptype);
            p_size.push(size);
            p_container.append_str(container);
        }

        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                i64_col(p_partkey),
                str_col(p_name),
                str_col(p_mfgr),
                str_col(p_category),
                str_col(p_brand1),
                str_col(p_color),
                str_col(p_type),
                i32_col(p_size),
                str_col(p_container),
            ],
            len,
        )
        .map_err(BenchError::from_vector)?;
        writer.write_batch(&batch).map_err(BenchError::from_io)?;
        start += len;
    }

    writer.finish().map_err(BenchError::from_io)
}

struct LineorderGenSpec<'a> {
    total_rows: usize,
    batch_rows: usize,
    num_customers: u64,
    num_parts: u64,
    num_suppliers: u64,
    days_by_year: &'a DaysByYear,
    all_datekeys: &'a [i32],
}

fn stream_lineorder_parquet_range(
    path: &Path,
    rows: Range<usize>,
    rng_seed: u64,
    spec: &LineorderGenSpec<'_>,
) -> exn::Result<(), BenchError> {
    let schema = Arc::new(lineorder_schema());
    let mut writer =
        StreamingParquetWriter::new(path, &schema, spec.batch_rows).map_err(BenchError::from_io)?;
    let mut rng = FastRng::new(rng_seed);
    let mut produced = rows.start;
    let end_row = rows.end;
    let step = spec.batch_rows.max(1);

    while produced < end_row {
        let len = (end_row - produced).min(step);
        let mut lo_orderkey = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_linenumber = MutableBuffer::<i32>::with_capacity(len);
        let mut lo_custkey = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_partkey = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_suppkey = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_orderdate = MutableBuffer::<i32>::with_capacity(len);
        let mut lo_orderpriority = StringViewBuilder::with_capacity(len);
        let mut lo_shippriority = MutableBuffer::<i32>::with_capacity(len);
        let mut lo_quantity = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_extendedprice = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_ordtotalprice = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_discount = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_revenue = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_supplycost = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_tax = MutableBuffer::<i64>::with_capacity(len);
        let mut lo_commitdate = MutableBuffer::<i32>::with_capacity(len);
        let mut lo_shipmode = StringViewBuilder::with_capacity(len);

        for i in 0..len {
            let g = produced + i;
            let orderkey = (g / 4 + 1) as i64;
            let linenum = ((g % 4) + 1) as i32;
            let custkey = rng.gen_range(1, spec.num_customers + 1) as i64;
            let partkey = rng.gen_range(1, spec.num_parts + 1) as i64;
            let suppkey = rng.gen_range(1, spec.num_suppliers + 1) as i64;

            // Keep years in order across shards and row groups.
            let year_idx = (((g as u128) * 7) / (spec.total_rows.max(1) as u128)).min(6) as usize;
            let yr_days = &spec.days_by_year[year_idx];
            let (orderdate, od_pos) = yr_days[(rng.next_u64() as usize) % yr_days.len()];
            let commit_offset = rng.gen_range(30, 91) as usize;
            let commitdate =
                spec.all_datekeys[(od_pos + commit_offset).min(spec.all_datekeys.len() - 1)];

            let qty = rng.gen_range(1, 51) as i64;
            let retail_cents = (900 + ((partkey - 1) % 1000)) * 100;
            let ext_price = qty * retail_cents;
            let discount = rng.gen_range(0, 11) as i64;
            let tax = rng.gen_range(0, 9) as i64;
            let revenue = ext_price * (100 - discount) / 100;
            let supplycost = (retail_cents * 60) / 100;
            let ordtotal = ext_price;

            lo_orderkey.push(orderkey);
            lo_linenumber.push(linenum);
            lo_custkey.push(custkey);
            lo_partkey.push(partkey);
            lo_suppkey.push(suppkey);
            lo_orderdate.push(orderdate);
            lo_orderpriority.append_str(PRIORITIES[(rng.next_u64() as usize) % PRIORITIES.len()]);
            lo_shippriority.push(0);
            lo_quantity.push(qty);
            lo_extendedprice.push(ext_price);
            lo_ordtotalprice.push(ordtotal);
            lo_discount.push(discount);
            lo_revenue.push(revenue);
            lo_supplycost.push(supplycost);
            lo_tax.push(tax);
            lo_commitdate.push(commitdate);
            lo_shipmode.append_str(SHIPMODES[(rng.next_u64() as usize) % SHIPMODES.len()]);
        }

        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                i64_col(lo_orderkey),
                i32_col(lo_linenumber),
                i64_col(lo_custkey),
                i64_col(lo_partkey),
                i64_col(lo_suppkey),
                i32_col(lo_orderdate),
                str_col(lo_orderpriority),
                i32_col(lo_shippriority),
                i64_col(lo_quantity),
                i64_col(lo_extendedprice),
                i64_col(lo_ordtotalprice),
                i64_col(lo_discount),
                i64_col(lo_revenue),
                i64_col(lo_supplycost),
                i64_col(lo_tax),
                i32_col(lo_commitdate),
                str_col(lo_shipmode),
            ],
            len,
        )
        .map_err(BenchError::from_vector)?;
        writer.write_batch(&batch).map_err(BenchError::from_io)?;
        produced += len;
    }

    writer.finish().map_err(BenchError::from_io)
}

fn clean_table_path(data_dir: &Path, table: &str) -> exn::Result<(), BenchError> {
    let dir = data_dir.join(table);
    if dir.is_dir() {
        std::fs::remove_dir_all(&dir).map_err(|e| {
            BenchError::internal(format!("Failed to remove {}: {e}", dir.display()))
        })?;
    }
    let single = data_dir.join(format!("{table}.parquet"));
    if single.is_file() {
        std::fs::remove_file(&single).map_err(|e| {
            BenchError::internal(format!("Failed to remove {}: {e}", single.display()))
        })?;
    }
    Ok(())
}

fn shard_seed(base: u64, shard_idx: usize) -> u64 {
    if shard_idx == 0 {
        base
    } else {
        base.wrapping_add((shard_idx as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15))
    }
}

fn run_parallel_shards<F>(shards: usize, max_threads: usize, f: F) -> exn::Result<(), BenchError>
where
    F: Fn(usize) -> exn::Result<(), BenchError> + Sync,
{
    let workers = shards.min(max_threads.max(1)).max(1);
    if workers <= 1 {
        for s in 0..shards {
            f(s)?;
        }
        return Ok(());
    }
    let next_shard = std::sync::atomic::AtomicUsize::new(0);
    let err_slot: parking_lot::Mutex<Option<exn::Exn<BenchError>>> = parking_lot::Mutex::new(None);
    let f_ref = &f;
    let next_ref = &next_shard;
    let err_ref = &err_slot;
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(move || {
                loop {
                    let s = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if s >= shards {
                        break;
                    }
                    if err_ref.lock().is_some() {
                        break;
                    }
                    if let Err(e) = f_ref(s) {
                        let mut guard = err_ref.lock();
                        if guard.is_none() {
                            *guard = Some(e);
                        }
                        break;
                    }
                }
            });
        }
    });
    if let Some(e) = err_slot.into_inner() {
        return Err(e);
    }
    Ok(())
}

pub(crate) fn ensure_ssb_dataset(
    data_dir: &Path,
    sf: usize,
    row_group_size: usize,
    shards: usize,
    threads: usize,
    regen: bool,
) -> exn::Result<SsbPaths, BenchError> {
    let scaled_rows = |base: usize| {
        base.checked_mul(sf)
            .ok_or_else(|| BenchError::internal("SSB scale factor overflows row count"))
    };
    let num_customers = scaled_rows(30_000)?;
    let num_suppliers = scaled_rows(2_000)?;
    let num_parts = scaled_rows(200_000)?;
    let num_lineorders = scaled_rows(6_000_000)?;
    let incomplete = data_dir.join(".ssb-incomplete");
    if !regen {
        if incomplete.exists() {
            return Err(BenchError::internal(format!(
                "SSB data in {} is incomplete; use --regen to rebuild it",
                data_dir.display()
            ))
            .into());
        }
        if let (Some(ddate), Some(customer), Some(supplier), Some(part), Some(lineorder)) = (
            discover_ssb_table(data_dir, "ddate"),
            discover_ssb_table(data_dir, "customer"),
            discover_ssb_table(data_dir, "supplier"),
            discover_ssb_table(data_dir, "part"),
            discover_ssb_table(data_dir, "lineorder"),
        ) {
            for (name, paths, expected) in [
                ("customer", &customer, num_customers),
                ("supplier", &supplier, num_suppliers),
                ("part", &part, num_parts),
                ("lineorder", &lineorder, num_lineorders),
            ] {
                let source =
                    ParquetTableSource::open(name, paths.clone()).map_err(BenchError::from_io)?;
                let actual = source
                    .estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value)
                    .unwrap_or_default();
                if actual != expected as u64 {
                    return Err(BenchError::internal(format!("SSB table {name} has {actual} rows, expected {expected} for SF={sf}; use --regen to rebuild the dataset")).into());
                }
            }
            println!(
                "Using existing SSB SF={sf} Parquet files in {} (lineorder={} files, part={} files, customer={} files)",
                data_dir.display(),
                lineorder.len(),
                part.len(),
                customer.len()
            );
            return Ok(SsbPaths {
                ddate,
                customer,
                supplier,
                part,
                lineorder,
            });
        }
    }

    std::fs::create_dir_all(data_dir).map_err(|e| {
        BenchError::internal(format!("Failed to create {}: {e}", data_dir.display()))
    })?;
    std::fs::write(&incomplete, b"SSB generation in progress\n").map_err(|e| {
        BenchError::internal(format!(
            "Failed to mark {} incomplete: {e}",
            data_dir.display()
        ))
    })?;
    for tbl in SSB_TABLES {
        clean_table_path(data_dir, tbl)?;
    }

    let t0 = Instant::now();
    let shards = shards.max(1);

    let ddate_path = data_dir.join("ddate.parquet");
    let (ddate_rv, days_by_year, all_datekeys) = generate_ddate();
    write_parquet_file(&ddate_path, &ddate_schema(), &[ddate_rv], row_group_size)
        .map_err(BenchError::from_io)?;

    let supplier_path = data_dir.join("supplier.parquet");
    let supp_rv = generate_supplier(num_suppliers);
    write_parquet_file(
        &supplier_path,
        &supplier_schema(),
        &[supp_rv],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    type RangeWriter<'a> =
        &'a (dyn Fn(&Path, usize, usize, u64) -> exn::Result<(), BenchError> + Sync);
    let generate_table = |table: &str,
                          total_rows: usize,
                          base_seed: u64,
                          sharded: bool,
                          write_range: RangeWriter<'_>|
     -> exn::Result<Vec<PathBuf>, BenchError> {
        if sharded {
            let dir = data_dir.join(table);
            std::fs::create_dir_all(&dir).map_err(|e| {
                BenchError::internal(format!("Failed to create {}: {e}", dir.display()))
            })?;
            let out_paths: Vec<PathBuf> = (0..shards)
                .map(|s| dir.join(format!("part-{s:03}.parquet")))
                .collect();
            run_parallel_shards(shards, threads, |s| {
                let (start, end) = shard_row_range(s, shards, total_rows);
                write_range(&out_paths[s], start, end, shard_seed(base_seed, s))
            })?;
            Ok(out_paths)
        } else {
            let p = data_dir.join(format!("{table}.parquet"));
            write_range(&p, 0, total_rows, base_seed)?;
            Ok(vec![p])
        }
    };

    let customer_paths = generate_table(
        "customer",
        num_customers,
        101,
        shards > 1 && num_customers > 1_000_000,
        &|p, start, end, seed| stream_customer_parquet_range(p, start, end, row_group_size, seed),
    )?;
    let part_paths = generate_table(
        "part",
        num_parts,
        303,
        shards > 1 && num_parts > 1_000_000,
        &|p, start, end, seed| stream_part_parquet_range(p, start, end, row_group_size, seed),
    )?;
    let lineorder_spec = LineorderGenSpec {
        total_rows: num_lineorders,
        batch_rows: row_group_size,
        num_customers: num_customers as u64,
        num_parts: num_parts as u64,
        num_suppliers: num_suppliers as u64,
        days_by_year: &days_by_year,
        all_datekeys: &all_datekeys,
    };
    let lineorder_paths = generate_table(
        "lineorder",
        num_lineorders,
        404,
        shards > 1,
        &|p, start, end, seed| stream_lineorder_parquet_range(p, start..end, seed, &lineorder_spec),
    )?;

    std::fs::remove_file(&incomplete).map_err(|e| {
        BenchError::internal(format!("Failed to mark SSB generation complete: {e}"))
    })?;
    println!(
        "Generated SSB SF={sf} dataset (lineorder={num_lineorders} [{lo_f} files], part={num_parts} [{p_f} files], customer={num_customers} [{c_f} files], supplier={num_suppliers}, rg={row_group_size}) in {:.2} s",
        t0.elapsed().as_secs_f64(),
        lo_f = lineorder_paths.len(),
        p_f = part_paths.len(),
        c_f = customer_paths.len(),
    );
    Ok(SsbPaths {
        ddate: vec![ddate_path],
        customer: customer_paths,
        supplier: vec![supplier_path],
        part: part_paths,
        lineorder: lineorder_paths,
    })
}
