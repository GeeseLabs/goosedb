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

//! Deterministic relational rows for the TPC-H sample.

use std::fmt::Write;
use std::ops::Range;

use exn::Result;
use goose_ir::DataType;
use goose_ir::days_from_civil;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::Vector;

use super::fixed_values;
use super::random;
use super::scaled_rows;
use super::string_flat_vector;

const REGION: u64 = 1;
const NATION: u64 = 2;
const SUPPLIER: u64 = 3;
const CUSTOMER: u64 = 4;
const PART: u64 = 5;
const PARTSUPP: u64 = 6;
const ORDERS: u64 = 7;
const LINEITEM: u64 = 8;

pub(super) const TABLES: &[&str] = &[
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];

const DECIMAL: DataType = DataType::Decimal(15, 2);
const REGIONS: [&str; 5] = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];
const NATIONS: [(&str, i32); 25] = [
    ("ALGERIA", 0),
    ("ARGENTINA", 1),
    ("BRAZIL", 1),
    ("CANADA", 1),
    ("EGYPT", 4),
    ("ETHIOPIA", 0),
    ("FRANCE", 3),
    ("GERMANY", 3),
    ("INDIA", 2),
    ("INDONESIA", 2),
    ("IRAN", 4),
    ("IRAQ", 4),
    ("JAPAN", 2),
    ("JORDAN", 4),
    ("KENYA", 0),
    ("MOROCCO", 0),
    ("MOZAMBIQUE", 0),
    ("PERU", 1),
    ("CHINA", 2),
    ("ROMANIA", 3),
    ("SAUDI ARABIA", 4),
    ("VIETNAM", 2),
    ("RUSSIA", 3),
    ("UNITED KINGDOM", 3),
    ("UNITED STATES", 1),
];
const COLORS: [&str; 92] = [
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
    "brown",
    "burlywood",
    "burnished",
    "chartreuse",
    "chiffon",
    "chocolate",
    "coral",
    "cornflower",
    "cornsilk",
    "cream",
    "cyan",
    "dark",
    "deep",
    "dim",
    "dodger",
    "drab",
    "firebrick",
    "floral",
    "forest",
    "frosted",
    "gainsboro",
    "ghost",
    "goldenrod",
    "green",
    "grey",
    "honeydew",
    "hot",
    "indian",
    "ivory",
    "khaki",
    "lace",
    "lavender",
    "lawn",
    "lemon",
    "light",
    "lime",
    "linen",
    "magenta",
    "maroon",
    "medium",
    "metallic",
    "midnight",
    "mint",
    "misty",
    "moccasin",
    "navajo",
    "navy",
    "olive",
    "orange",
    "orchid",
    "pale",
    "papaya",
    "peach",
    "peru",
    "pink",
    "plum",
    "powder",
    "puff",
    "purple",
    "red",
    "rose",
    "rosy",
    "royal",
    "saddle",
    "salmon",
    "sandy",
    "seashell",
    "sienna",
    "sky",
    "slate",
    "smoke",
    "snow",
    "spring",
    "steel",
    "tan",
    "thistle",
    "tomato",
    "turquoise",
    "violet",
    "wheat",
    "white",
    "yellow",
];
const TYPE_SIZES: [&str; 6] = ["STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO"];
const TYPE_FINISHES: [&str; 5] = ["ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED"];
const TYPE_MATERIALS: [&str; 5] = ["TIN", "NICKEL", "BRASS", "STEEL", "COPPER"];
const CONTAINER_SIZES: [&str; 5] = ["SM", "LG", "MED", "JUMBO", "WRAP"];
const CONTAINER_TYPES: [&str; 8] = ["CASE", "BOX", "BAG", "JAR", "PKG", "PACK", "CAN", "DRUM"];
const SEGMENTS: [&str; 5] = [
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "MACHINERY",
    "HOUSEHOLD",
];
const PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];
const INSTRUCTIONS: [&str; 4] = [
    "DELIVER IN PERSON",
    "COLLECT COD",
    "NONE",
    "TAKE BACK RETURN",
];
const MODES: [&str; 7] = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"];

const COMMENT_STARTS: [&str; 8] = [
    "Regular deliveries",
    "Frequent orders",
    "Scheduled shipments",
    "Pending orders",
    "Local partners",
    "New arrangements",
    "Routine requests",
    "Updated inventories",
];
const COMMENT_ENDS: [&str; 8] = [
    "were confirmed this week",
    "will arrive tomorrow",
    "require additional paperwork",
    "were reviewed before dispatch",
    "are ahead of schedule",
    "are ready for pickup",
    "remain with the regional team",
    "were entered in the ledger",
];
const STREETS: [&str; 8] = [
    "Cedar Avenue",
    "Maple Road",
    "River Lane",
    "Granite Way",
    "Oak Street",
    "Mill Road",
    "Pine Court",
    "Harbor Drive",
];

type Columns = &'static [(&'static str, DataType)];

const REGION_COLUMNS: Columns = &[
    ("r_regionkey", DataType::Int32),
    ("r_name", DataType::Utf8),
    ("r_comment", DataType::Utf8),
];
const NATION_COLUMNS: Columns = &[
    ("n_nationkey", DataType::Int32),
    ("n_name", DataType::Utf8),
    ("n_regionkey", DataType::Int32),
    ("n_comment", DataType::Utf8),
];
const SUPPLIER_COLUMNS: Columns = &[
    ("s_suppkey", DataType::Int64),
    ("s_name", DataType::Utf8),
    ("s_address", DataType::Utf8),
    ("s_nationkey", DataType::Int32),
    ("s_phone", DataType::Utf8),
    ("s_acctbal", DECIMAL),
    ("s_comment", DataType::Utf8),
];
const CUSTOMER_COLUMNS: Columns = &[
    ("c_custkey", DataType::Int64),
    ("c_name", DataType::Utf8),
    ("c_address", DataType::Utf8),
    ("c_nationkey", DataType::Int32),
    ("c_phone", DataType::Utf8),
    ("c_acctbal", DECIMAL),
    ("c_mktsegment", DataType::Utf8),
    ("c_comment", DataType::Utf8),
];
const PART_COLUMNS: Columns = &[
    ("p_partkey", DataType::Int64),
    ("p_name", DataType::Utf8),
    ("p_mfgr", DataType::Utf8),
    ("p_brand", DataType::Utf8),
    ("p_type", DataType::Utf8),
    ("p_size", DataType::Int32),
    ("p_container", DataType::Utf8),
    ("p_retailprice", DECIMAL),
    ("p_comment", DataType::Utf8),
];
const PARTSUPP_COLUMNS: Columns = &[
    ("ps_partkey", DataType::Int64),
    ("ps_suppkey", DataType::Int64),
    ("ps_availqty", DataType::Int32),
    ("ps_supplycost", DECIMAL),
    ("ps_comment", DataType::Utf8),
];
const ORDER_COLUMNS: Columns = &[
    ("o_orderkey", DataType::Int64),
    ("o_custkey", DataType::Int64),
    ("o_orderstatus", DataType::Utf8),
    ("o_totalprice", DECIMAL),
    ("o_orderdate", DataType::Date32),
    ("o_orderpriority", DataType::Utf8),
    ("o_clerk", DataType::Utf8),
    ("o_shippriority", DataType::Int32),
    ("o_comment", DataType::Utf8),
];
const LINEITEM_COLUMNS: Columns = &[
    ("l_orderkey", DataType::Int64),
    ("l_partkey", DataType::Int64),
    ("l_suppkey", DataType::Int64),
    ("l_linenumber", DataType::Int32),
    ("l_quantity", DECIMAL),
    ("l_extendedprice", DECIMAL),
    ("l_discount", DECIMAL),
    ("l_tax", DECIMAL),
    ("l_returnflag", DataType::Utf8),
    ("l_linestatus", DataType::Utf8),
    ("l_shipdate", DataType::Date32),
    ("l_commitdate", DataType::Date32),
    ("l_receiptdate", DataType::Date32),
    ("l_shipinstruct", DataType::Utf8),
    ("l_shipmode", DataType::Utf8),
    ("l_comment", DataType::Utf8),
];

pub(super) fn columns(table: &str) -> Option<Columns> {
    Some(match table {
        "region" => REGION_COLUMNS,
        "nation" => NATION_COLUMNS,
        "supplier" => SUPPLIER_COLUMNS,
        "customer" => CUSTOMER_COLUMNS,
        "part" => PART_COLUMNS,
        "partsupp" => PARTSUPP_COLUMNS,
        "orders" => ORDER_COLUMNS,
        "lineitem" => LINEITEM_COLUMNS,
        _ => return None,
    })
}

fn order_rows(sf: f64) -> u64 {
    scaled_rows(1_500_000, sf)
}

pub(super) fn row_count(table: &str, sf: f64) -> u64 {
    match table {
        "region" => u64::from(sf != 0.0) * REGIONS.len() as u64,
        "nation" => u64::from(sf != 0.0) * NATIONS.len() as u64,
        "supplier" => scaled_rows(10_000, sf),
        "customer" => scaled_rows(150_000, sf),
        "part" => scaled_rows(200_000, sf),
        "partsupp" => scaled_rows(200_000, sf) * 4,
        "orders" => order_rows(sf),
        "lineitem" => {
            let orders = order_rows(sf);
            (orders / 8) * 32 + LINE_PREFIX[(orders % 8) as usize] as u64
        }
        _ => 0,
    }
}

// Each order block has a rotated permutation of these eight line counts. Its
// total is 32, so locating a line requires only a block calculation and a lookup.
const LINE_PREFIX: [usize; 9] = [0, 1, 3, 6, 10, 15, 21, 28, 32];
const ORDER_BY_LINE: [usize; 32] = [
    0, 1, 1, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 4, 5, 5, 5, 5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 7, 7, 7,
];

fn ints(rows: Range<u64>, value: impl Fn(u64) -> i32) -> Vector {
    Vector::Flat(FlatVector::Int32 {
        values: fixed_values(rows, value),
        nulls: None,
    })
}

fn keys(rows: Range<u64>, value: impl Fn(u64) -> u64) -> Vector {
    Vector::Flat(FlatVector::Int64 {
        values: fixed_values(rows, |row| value(row) as i64),
        nulls: None,
    })
}

fn decimal(rows: Range<u64>, coefficient: impl Fn(u64) -> i64) -> Vector {
    Vector::Flat(FlatVector::Decimal128 {
        values: fixed_values(rows, |row| i128::from(coefficient(row))),
        precision: 15,
        scale: 2,
        nulls: None,
    })
}

fn dates(rows: Range<u64>, value: impl Fn(u64) -> i32) -> Vector {
    Vector::Flat(FlatVector::Date32 {
        values: fixed_values(rows, value),
        nulls: None,
    })
}

fn text(rows: Range<u64>, value: impl Fn(u64, &mut String)) -> Result<Vector, IoError> {
    Ok(Vector::Flat(string_flat_vector(rows, value)?))
}

fn order_key(row: u64) -> u64 {
    (row / 8) * 32 + (row % 8) + 1
}

fn retail_price(part_key: u64) -> i64 {
    (90_000 + (part_key / 10) % 20_001 + 100 * (part_key % 1_000)) as i64
}

struct Generator {
    seed: u64,
    sf: f64,
    orders: u64,
    customers: u64,
    parts: u64,
    suppliers: u64,
    first_order_day: i32,
    order_days: u64,
    current_day: i32,
}

impl Generator {
    fn new(sf: f64, seed: u64) -> Self {
        let first_order_day = days_from_civil(1992, 1, 1);
        Self {
            seed,
            sf,
            orders: order_rows(sf),
            customers: scaled_rows(150_000, sf),
            parts: scaled_rows(200_000, sf),
            suppliers: scaled_rows(10_000, sf),
            first_order_day,
            order_days: (days_from_civil(1998, 8, 2) - first_order_day + 1) as u64,
            current_day: days_from_civil(1995, 6, 17),
        }
    }

    fn pick(&self, table: u64, row: u64, tag: u64, count: u64) -> u64 {
        random(self.seed, table, row, tag) % count
    }

    fn word(&self, table: u64, row: u64, tag: u64, choices: &[&'static str]) -> &'static str {
        choices[self.pick(table, row, tag, choices.len() as u64) as usize]
    }

    fn comment(&self, table: u64, row: u64, scratch: &mut String) {
        write!(
            scratch,
            "{} {}.",
            self.word(table, row, 100, &COMMENT_STARTS),
            self.word(table, row, 101, &COMMENT_ENDS)
        )
        .unwrap();
    }

    fn address(&self, table: u64, row: u64, scratch: &mut String) {
        write!(
            scratch,
            "{} {}",
            self.pick(table, row, 20, 9_999) + 1,
            self.word(table, row, 21, &STREETS)
        )
        .unwrap();
    }

    fn phone(&self, table: u64, row: u64, nation: u64, scratch: &mut String) {
        write!(
            scratch,
            "{:02}-{:03}-{:03}-{:04}",
            nation + 10,
            100 + self.pick(table, row, 22, 900),
            100 + self.pick(table, row, 23, 900),
            1_000 + self.pick(table, row, 24, 9_000)
        )
        .unwrap();
    }

    fn balance(&self, table: u64, row: u64) -> i64 {
        self.pick(table, row, 25, 1_099_999) as i64 - 99_999
    }

    fn supplier_nation(&self, row: u64) -> u64 {
        let nations = NATIONS.len() as u64;
        (row + self.pick(SUPPLIER, row / nations, 26, nations)) % nations
    }

    fn customer_nation(&self, row: u64) -> u64 {
        self.pick(CUSTOMER, row, 26, NATIONS.len() as u64)
    }

    fn manufacturer(&self, row: u64) -> u64 {
        self.pick(PART, row, 27, 5) + 1
    }

    fn part_name(&self, row: u64, scratch: &mut String) {
        // Draw without replacement, translating a rank in the remaining colors
        // into the original list by skipping the previously selected indices.
        let mut selected = [COLORS.len(); 5];
        for count in 0..selected.len() {
            let mut color =
                self.pick(PART, row, 30 + count as u64, (COLORS.len() - count) as u64) as usize;
            for &prior in &selected[..count] {
                color += usize::from(prior <= color);
            }
            if count != 0 {
                scratch.push(' ');
            }
            scratch.push_str(COLORS[color]);
            let position = selected[..count].partition_point(|&prior| prior < color);
            selected.copy_within(position..count, position + 1);
            selected[position] = color;
        }
    }

    fn part_supplier(&self, part_key: u64, slot: u64) -> u64 {
        let start = self.pick(PARTSUPP, part_key - 1, 1, self.suppliers);
        (start + slot * self.suppliers / 4) % self.suppliers + 1
    }

    fn order_customer(&self, order: u64) -> u64 {
        let eligible = self.customers - self.customers / 3;
        let rank = self.pick(ORDERS, order, 1, eligible);
        rank + rank / 2 + 1
    }

    fn order_date(&self, order: u64) -> i32 {
        let weeks = self.order_days.div_ceil(7);
        let first_day = (order * weeks / self.orders) * 7;
        let jitter = self.pick(ORDERS, order, 2, (self.order_days - first_day).min(7));
        self.first_order_day + (first_day + jitter) as i32
    }

    fn block_rotation(&self, block: u64) -> usize {
        // Keep the final partial block in canonical order so its row count
        // depends only on scale, including when there are fewer than eight orders.
        if block < self.orders / 8 {
            self.pick(ORDERS, block, 3, 8) as usize
        } else {
            0
        }
    }

    fn order_lines(&self, order: u64) -> Range<u64> {
        let block = order / 8;
        let rotation = self.block_rotation(block);
        let ordinal = (order as usize % 8 + rotation) % 8;
        let start = (LINE_PREFIX[ordinal] + 32 - LINE_PREFIX[rotation]) % 32;
        let start = block * 32 + start as u64;
        start..start + (LINE_PREFIX[ordinal + 1] - LINE_PREFIX[ordinal]) as u64
    }

    fn line_order_and_number(&self, row: u64) -> (u64, i32) {
        let block = row / 32;
        let rotation = self.block_rotation(block);
        let position = ((row % 32) as usize + LINE_PREFIX[rotation]) % 32;
        let ordinal = ORDER_BY_LINE[position];
        (
            block * 8 + ((ordinal + 8 - rotation) % 8) as u64,
            (position - LINE_PREFIX[ordinal] + 1) as i32,
        )
    }

    fn line_part(&self, row: u64) -> u64 {
        self.pick(LINEITEM, row, 1, self.parts) + 1
    }

    fn quantity(&self, row: u64, order: u64) -> i64 {
        // Bulk orders contain consistently larger lots, while individual
        // line quantities still vary independently within each order class.
        if self.pick(ORDERS, order, 4, 10) == 0 {
            40 + self.pick(LINEITEM, row, 3, 11) as i64
        } else {
            1 + self.pick(LINEITEM, row, 3, 50) as i64
        }
    }

    fn line_price(&self, row: u64, order: u64) -> i64 {
        self.quantity(row, order) * retail_price(self.line_part(row))
    }

    fn discount(&self, row: u64) -> i64 {
        self.pick(LINEITEM, row, 4, 11) as i64
    }

    fn tax(&self, row: u64) -> i64 {
        self.pick(LINEITEM, row, 5, 9) as i64
    }

    fn ship_date(&self, row: u64, order_date: i32) -> i32 {
        order_date + 1 + self.pick(LINEITEM, row, 6, 121) as i32
    }

    fn receive_date(&self, row: u64, ship_date: i32) -> i32 {
        ship_date + 1 + self.pick(LINEITEM, row, 8, 30) as i32
    }

    fn order_status(&self, order: u64) -> char {
        let order_date = self.order_date(order);
        let lines = self.order_lines(order);
        let shipped = lines
            .clone()
            .filter(|&row| self.ship_date(row, order_date) <= self.current_day)
            .count();
        if shipped == 0 {
            'O'
        } else if shipped as u64 == lines.end - lines.start {
            'F'
        } else {
            'P'
        }
    }

    fn order_total(&self, order: u64) -> i64 {
        self.order_lines(order)
            .map(|row| {
                self.line_price(row, order) * (100 - self.discount(row)) * (100 + self.tax(row))
            })
            .sum::<i64>()
            .div_euclid(10_000)
    }
}

pub(super) fn column(
    table: &str,
    index: usize,
    sf: f64,
    seed: u64,
    start: u64,
    len: usize,
) -> Result<Vector, IoError> {
    let g = Generator::new(sf, seed);
    let rows = start..start + len as u64;
    let vector = match (table, index) {
        ("region", 0) | ("nation", 0) => ints(rows, |row| row as i32),
        ("region", 1) => text(rows, |row, s| s.push_str(REGIONS[row as usize]))?,
        ("region", 2) => text(rows, |row, s| g.comment(REGION, row, s))?,
        ("nation", 1) => text(rows, |row, s| s.push_str(NATIONS[row as usize].0))?,
        ("nation", 2) => ints(rows, |row| NATIONS[row as usize].1),
        ("nation", 3) => text(rows, |row, s| g.comment(NATION, row, s))?,
        ("supplier" | "customer" | "part", 0) => keys(rows, |row| row + 1),
        ("supplier", 1) => text(rows, |row, s| write!(s, "Supplier#{:09}", row + 1).unwrap())?,
        ("supplier", 2) => text(rows, |row, s| g.address(SUPPLIER, row, s))?,
        ("supplier", 3) => ints(rows, |row| g.supplier_nation(row) as i32),
        ("supplier", 4) => text(rows, |row, s| {
            g.phone(SUPPLIER, row, g.supplier_nation(row), s)
        })?,
        ("supplier", 5) => decimal(rows, |row| g.balance(SUPPLIER, row)),
        ("supplier", 6) => text(rows, |row, s| {
            // Separate residues keep both rare remarks disjoint at any scale.
            let residue = (row + g.pick(SUPPLIER, row / 500, 28, 500)) % 500;
            match residue {
                0 => s.push_str("Customer service reports Complaints about delayed orders."),
                250 => s.push_str("Customer service Recommends the new delivery schedule."),
                _ => g.comment(SUPPLIER, row, s),
            }
        })?,
        ("customer", 1) => text(rows, |row, s| write!(s, "Customer#{:09}", row + 1).unwrap())?,
        ("customer", 2) => text(rows, |row, s| g.address(CUSTOMER, row, s))?,
        ("customer", 3) => ints(rows, |row| g.customer_nation(row) as i32),
        ("customer", 4) => text(rows, |row, s| {
            g.phone(CUSTOMER, row, g.customer_nation(row), s)
        })?,
        ("customer", 5) => decimal(rows, |row| g.balance(CUSTOMER, row)),
        ("customer", 6) => text(rows, |row, s| {
            s.push_str(g.word(CUSTOMER, row, 6, &SEGMENTS))
        })?,
        ("customer", 7) => text(rows, |row, s| g.comment(CUSTOMER, row, s))?,
        ("part", 1) => text(rows, |row, s| g.part_name(row, s))?,
        ("part", 2) => text(rows, |row, s| {
            write!(s, "Manufacturer#{}", g.manufacturer(row)).unwrap()
        })?,
        ("part", 3) => text(rows, |row, s| {
            write!(
                s,
                "Brand#{}{}",
                g.manufacturer(row),
                1 + g.pick(PART, row, 3, 5)
            )
            .unwrap();
        })?,
        ("part", 4) => text(rows, |row, s| {
            write!(
                s,
                "{} {} {}",
                g.word(PART, row, 40, &TYPE_SIZES),
                g.word(PART, row, 41, &TYPE_FINISHES),
                g.word(PART, row, 42, &TYPE_MATERIALS)
            )
            .unwrap();
        })?,
        ("part", 5) => ints(rows, |row| 1 + g.pick(PART, row, 5, 50) as i32),
        ("part", 6) => text(rows, |row, s| {
            write!(
                s,
                "{} {}",
                g.word(PART, row, 60, &CONTAINER_SIZES),
                g.word(PART, row, 61, &CONTAINER_TYPES)
            )
            .unwrap();
        })?,
        ("part", 7) => decimal(rows, |row| retail_price(row + 1)),
        ("part", 8) => text(rows, |row, s| g.comment(PART, row, s))?,
        ("partsupp", 0) => keys(rows, |row| row / 4 + 1),
        ("partsupp", 1) => keys(rows, |row| g.part_supplier(row / 4 + 1, row % 4)),
        ("partsupp", 2) => ints(rows, |row| 1 + g.pick(PARTSUPP, row, 2, 9_999) as i32),
        ("partsupp", 3) => decimal(rows, |row| 100 + g.pick(PARTSUPP, row, 3, 99_901) as i64),
        ("partsupp", 4) => text(rows, |row, s| g.comment(PARTSUPP, row, s))?,
        ("orders", 0) => keys(rows, order_key),
        ("orders", 1) => keys(rows, |row| g.order_customer(row)),
        ("orders", 2) => text(rows, |row, s| s.push(g.order_status(row)))?,
        ("orders", 3) => decimal(rows, |row| g.order_total(row)),
        ("orders", 4) => dates(rows, |row| g.order_date(row)),
        ("orders", 5) => text(rows, |row, s| {
            s.push_str(g.word(ORDERS, row, 5, &PRIORITIES))
        })?,
        ("orders", 6) => {
            let clerks = scaled_rows(1_000, g.sf);
            text(rows, |row, s| {
                write!(s, "Clerk#{:09}", 1 + g.pick(ORDERS, row, 6, clerks)).unwrap()
            })?
        }
        ("orders", 7) => ints(rows, |_| 0),
        ("orders", 8) => text(rows, |row, s| {
            if g.pick(ORDERS, row, 8, 10) == 0 {
                s.push_str("The dispatch team reviewed special requests before shipment.");
            } else {
                g.comment(ORDERS, row, s);
            }
        })?,
        ("lineitem", 0) => keys(rows, |row| order_key(g.line_order_and_number(row).0)),
        ("lineitem", 1) => keys(rows, |row| g.line_part(row)),
        ("lineitem", 2) => keys(rows, |row| {
            g.part_supplier(g.line_part(row), g.pick(LINEITEM, row, 2, 4))
        }),
        ("lineitem", 3) => ints(rows, |row| g.line_order_and_number(row).1),
        ("lineitem", 4) => decimal(rows, |row| {
            100 * g.quantity(row, g.line_order_and_number(row).0)
        }),
        ("lineitem", 5) => decimal(rows, |row| {
            g.line_price(row, g.line_order_and_number(row).0)
        }),
        ("lineitem", 6) => decimal(rows, |row| g.discount(row)),
        ("lineitem", 7) => decimal(rows, |row| g.tax(row)),
        ("lineitem", 8) => text(rows, |row, s| {
            let order_date = g.order_date(g.line_order_and_number(row).0);
            let receive_date = g.receive_date(row, g.ship_date(row, order_date));
            s.push(if receive_date > g.current_day {
                'N'
            } else if g.pick(LINEITEM, row, 9, 2) == 0 {
                'R'
            } else {
                'A'
            });
        })?,
        ("lineitem", 9) => text(rows, |row, s| {
            let order_date = g.order_date(g.line_order_and_number(row).0);
            s.push(if g.ship_date(row, order_date) > g.current_day {
                'O'
            } else {
                'F'
            });
        })?,
        ("lineitem", 10) => dates(rows, |row| {
            g.ship_date(row, g.order_date(g.line_order_and_number(row).0))
        }),
        ("lineitem", 11) => dates(rows, |row| {
            g.order_date(g.line_order_and_number(row).0) + 30 + g.pick(LINEITEM, row, 7, 61) as i32
        }),
        ("lineitem", 12) => dates(rows, |row| {
            g.receive_date(
                row,
                g.ship_date(row, g.order_date(g.line_order_and_number(row).0)),
            )
        }),
        ("lineitem", 13) => text(rows, |row, s| {
            s.push_str(g.word(LINEITEM, row, 10, &INSTRUCTIONS))
        })?,
        ("lineitem", 14) => text(rows, |row, s| s.push_str(g.word(LINEITEM, row, 11, &MODES)))?,
        ("lineitem", 15) => text(rows, |row, s| g.comment(LINEITEM, row, s))?,
        _ => exn::bail!(IoError::invalid_sql(format!(
            "Invalid TPC-H column {index} for {table}"
        ))),
    };
    Ok(vector)
}

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub fn order_line_ranges(sf: f64, seed: u64) -> impl Iterator<Item = Range<u64>> {
    let generator = Generator::new(sf, seed);
    (0..generator.orders).map(move |order| generator.order_lines(order))
}

/// Decision-support queries with fixed validation parameters, in query-number order.
pub(super) const QUERIES: &[(&str, &str)] = &[
    ("Pricing summary", include_str!("tpch_sql/q01.sql")),
    ("Lowest-cost suppliers", include_str!("tpch_sql/q02.sql")),
    (
        "Revenue from unshipped orders",
        include_str!("tpch_sql/q03.sql"),
    ),
    (
        "Order priority and late receipt",
        include_str!("tpch_sql/q04.sql"),
    ),
    (
        "Revenue from local suppliers",
        include_str!("tpch_sql/q05.sql"),
    ),
    (
        "Discount revenue forecast",
        include_str!("tpch_sql/q06.sql"),
    ),
    ("Bilateral trade volume", include_str!("tpch_sql/q07.sql")),
    ("Market share by year", include_str!("tpch_sql/q08.sql")),
    (
        "Product profit by nation and year",
        include_str!("tpch_sql/q09.sql"),
    ),
    (
        "Customers with the highest returned revenue",
        include_str!("tpch_sql/q10.sql"),
    ),
    ("High-value inventory", include_str!("tpch_sql/q11.sql")),
    (
        "Ship modes and order priority",
        include_str!("tpch_sql/q12.sql"),
    ),
    (
        "Distribution of orders per customer",
        include_str!("tpch_sql/q13.sql"),
    ),
    (
        "Promotional revenue share",
        include_str!("tpch_sql/q14.sql"),
    ),
    (
        "Highest-revenue suppliers",
        include_str!("tpch_sql/q15.sql"),
    ),
    (
        "Suppliers per eligible part group",
        include_str!("tpch_sql/q16.sql"),
    ),
    (
        "Revenue from small-quantity orders",
        include_str!("tpch_sql/q17.sql"),
    ),
    (
        "High-volume customer orders",
        include_str!("tpch_sql/q18.sql"),
    ),
    (
        "Revenue by brand and package ranges",
        include_str!("tpch_sql/q19.sql"),
    ),
    (
        "Suppliers with promotional inventory",
        include_str!("tpch_sql/q20.sql"),
    ),
    (
        "Suppliers responsible for late orders",
        include_str!("tpch_sql/q21.sql"),
    ),
    (
        "Potential customers by calling code",
        include_str!("tpch_sql/q22.sql"),
    ),
];
