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

//! TPC-DS Q24 and Q72 join graphs at scale factor 100. Distinct counts have the
//! shapes columnar footers give: most keys carry only an upper bound, some a
//! lower-bound point, and few an exact value.

use std::collections::BTreeSet;
use std::collections::HashMap;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::cardinality::estimate_cardinality;
use goose_ir::sum;
use goose_optimizer::Optimizer;
use goose_optimizer::test_utils::bound_field;
use goose_optimizer::test_utils::bound_scan;
use goose_optimizer::test_utils::inner_join;

#[derive(Clone, Copy)]
enum Distinct {
    Exact(u64),
    Upper(u64),
    Capped(u64, u64),
}

const SOURCE: Provenance = Provenance::ParquetFooter;

/// A column's distinct count and, where a predicate needs it, its value range.
type Column = (Distinct, Option<(i64, i64)>);

struct Footers {
    rows: HashMap<&'static str, u64>,
    columns: HashMap<&'static str, Column>,
}

impl StatisticsProvider for Footers {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: *self.rows.get(table)?,
                source: SOURCE,
            }),
            total_byte_size: None,
        })
    }

    fn column_stats(&self, _table: &str, column: &str) -> Option<ColumnStatistics> {
        let &(distinct, range) = self.columns.get(column)?;
        let distinct = match distinct {
            Distinct::Exact(value) => Estimate::Exact {
                value,
                source: SOURCE,
            },
            Distinct::Upper(limit) => Estimate::Upper {
                limit,
                source: SOURCE,
            },
            Distinct::Capped(point, limit) => Estimate::Capped {
                point,
                point_source: Provenance::Distribution,
                limit,
                limit_source: SOURCE,
            },
        };
        Some(ColumnStatistics {
            min_value: range.map(|(lo, _)| ScalarValue::Int64(lo)),
            max_value: range.map(|(_, hi)| ScalarValue::Int64(hi)),
            null_count: Some(0),
            nan_count: Some(0),
            distinct_count: Some(distinct),
        })
    }
}

fn sf100() -> Footers {
    use Distinct::Capped;
    use Distinct::Exact;
    use Distinct::Upper;
    let rows = HashMap::from([
        ("store_sales", 287_997_024),
        ("store_returns", 28_795_080),
        ("store", 402),
        ("item", 204_000),
        ("customer", 2_000_000),
        ("customer_address", 1_000_000),
        ("catalog_sales", 143_997_065),
        ("catalog_returns", 14_404_374),
        ("inventory", 783_000_000),
        ("warehouse", 15),
        ("customer_demographics", 1_920_800),
        ("household_demographics", 7_200),
        ("date_dim", 73_049),
        ("promotion", 1_000),
    ]);
    let columns = [
        ("ss_item_sk", Upper(204_000)),
        ("ss_ticket_number", Capped(24_000_000, 24_000_000)),
        ("ss_customer_sk", Capped(10_373, 2_000_000)),
        ("ss_store_sk", Capped(201, 401)),
        ("sr_item_sk", Upper(204_000)),
        ("sr_ticket_number", Upper(24_000_000)),
        ("s_store_sk", Upper(402)),
        ("s_zip", Capped(50, 50)),
        ("i_item_sk", Upper(204_000)),
        ("c_customer_sk", Upper(2_000_000)),
        ("c_current_addr_sk", Upper(1_000_000)),
        ("ca_address_sk", Upper(1_000_000)),
        ("ca_zip", Capped(4_617, 9_000)),
        ("cs_item_sk", Upper(204_000)),
        ("cs_order_number", Upper(16_000_000)),
        ("cs_sold_date_sk", Capped(1_836, 1_841)),
        ("cs_ship_date_sk", Capped(1_900, 1_950)),
        ("cs_bill_cdemo_sk", Upper(1_920_800)),
        ("cs_bill_hdemo_sk", Upper(7_200)),
        ("cs_promo_sk", Upper(1_000)),
        ("cr_item_sk", Upper(204_000)),
        ("cr_order_number", Upper(16_000_000)),
        ("inv_item_sk", Upper(204_000)),
        ("inv_date_sk", Capped(261, 1_830)),
        ("inv_warehouse_sk", Exact(15)),
        ("w_warehouse_sk", Upper(15)),
        ("cd_demo_sk", Upper(1_920_800)),
        ("hd_demo_sk", Upper(7_200)),
        ("d_date_sk", Upper(73_049)),
        ("d_week_seq", Exact(10_436)),
        ("p_promo_sk", Upper(1_000)),
    ];
    let mut columns: HashMap<_, _> = columns
        .into_iter()
        .map(|(name, distinct)| (name, (distinct, None)))
        .collect();
    columns.insert("s_market_id", (Exact(10), Some((1, 10))));
    columns.insert("d_year", (Exact(201), Some((1900, 2100))));
    columns.insert("hd_buy_potential", (Exact(6), None));
    columns.insert("cd_marital_status", (Exact(5), None));
    Footers { rows, columns }
}

struct Table {
    plan: LogicalPlan,
    fields: Vec<Field>,
}

impl Table {
    fn new(name: &str, columns: &[&str]) -> Self {
        let fields: Vec<_> = columns
            .iter()
            .map(|column| {
                let text = matches!(
                    *column,
                    "hd_buy_potential"
                        | "cd_marital_status"
                        | "s_zip"
                        | "ca_zip"
                        | "ca_country"
                        | "c_birth_country"
                );
                bound_field(
                    column,
                    if text {
                        DataType::Utf8
                    } else {
                        DataType::Int64
                    },
                )
            })
            .collect();
        let refs: Vec<_> = fields.iter().collect();
        Self {
            plan: bound_scan(name, &refs, vec![]),
            fields,
        }
    }

    fn col(&self, name: &str) -> Expr {
        col_ref(self.fields.iter().find(|f| f.name == name).unwrap())
    }

    fn id(&self) -> ColumnId {
        self.fields[0].column_id()
    }
}

fn join(
    left: LogicalPlan,
    right: LogicalPlan,
    kind: JoinType,
    on: Vec<(Expr, Expr)>,
) -> LogicalPlan {
    let mut plan = inner_join(left, right, vec![]);
    let LogicalPlan::Join {
        kind: join_kind,
        condition,
        ..
    } = &mut plan
    else {
        unreachable!();
    };
    *join_kind = JoinKind::Regular(kind);
    *condition = join_condition(on, None);
    plan
}

fn filter(input: LogicalPlan, predicates: Vec<Expr>) -> LogicalPlan {
    LogicalPlan::Filter {
        input: Box::new(input),
        predicate: goose_ir::combine_conjunction(predicates).unwrap(),
    }
}

/// The labelled scans below a node, identified by their first column.
fn leaves(plan: &LogicalPlan, labels: &[(ColumnId, &'static str)]) -> BTreeSet<&'static str> {
    if let LogicalPlan::TableScan(scan) = plan {
        return labels
            .iter()
            .filter(|(id, _)| scan.schema.index_of_id(*id).is_some())
            .map(|&(_, label)| label)
            .collect();
    }
    plan.children()
        .into_iter()
        .flat_map(|child| leaves(child, labels))
        .collect()
}

type Sides = (BTreeSet<&'static str>, BTreeSet<&'static str>);

fn joins(plan: &LogicalPlan, labels: &[(ColumnId, &'static str)], out: &mut Vec<Sides>) {
    if let LogicalPlan::Join { left, right, .. } = plan {
        out.push((leaves(left, labels), leaves(right, labels)));
    }
    for child in plan.children() {
        joins(child, labels, out);
    }
}

fn find_aggregate(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    matches!(plan, LogicalPlan::Aggregate { .. })
        .then_some(plan)
        .or_else(|| plan.children().into_iter().find_map(find_aggregate))
}

/// Returns the optimized `ssales` aggregate and the labels of its scans.
fn q24_ssales(match_zip: bool) -> (LogicalPlan, Vec<(ColumnId, &'static str)>) {
    let ss = Table::new(
        "store_sales",
        &[
            "ss_item_sk",
            "ss_ticket_number",
            "ss_customer_sk",
            "ss_store_sk",
            "ss_net_paid",
        ],
    );
    let sr = Table::new("store_returns", &["sr_item_sk", "sr_ticket_number"]);
    let s = Table::new("store", &["s_store_sk", "s_zip", "s_market_id"]);
    let i = Table::new("item", &["i_item_sk", "i_color"]);
    let c = Table::new(
        "customer",
        &["c_customer_sk", "c_current_addr_sk", "c_birth_country"],
    );
    let ca = Table::new(
        "customer_address",
        &["ca_address_sk", "ca_zip", "ca_country"],
    );
    let upper = Expr::ScalarFunction {
        func: ScalarFunc::Upper,
        args: vec![ca.col("ca_country")],
        data_type: DataType::Utf8,
    };
    let mut predicates = vec![
        ss.col("ss_ticket_number").eq(sr.col("sr_ticket_number")),
        ss.col("ss_item_sk").eq(sr.col("sr_item_sk")),
        ss.col("ss_customer_sk").eq(c.col("c_customer_sk")),
        ss.col("ss_item_sk").eq(i.col("i_item_sk")),
        ss.col("ss_store_sk").eq(s.col("s_store_sk")),
        c.col("c_current_addr_sk").eq(ca.col("ca_address_sk")),
        binary(c.col("c_birth_country"), BinaryOp::NotEq, upper),
        s.col("s_market_id").eq(lit(8_i64)),
    ];
    if match_zip {
        predicates.push(s.col("s_zip").eq(ca.col("ca_zip")));
    }
    let labels = vec![
        (ss.id(), "store_sales"),
        (sr.id(), "store_returns"),
        (s.id(), "store"),
        (i.id(), "item"),
        (c.id(), "customer"),
        (ca.id(), "customer_address"),
    ];
    let group_exprs = vec![i.col("i_color"), c.col("c_birth_country")];
    let paid = sum(ss.col("ss_net_paid"));
    let product = [sr.plan, s.plan, i.plan, c.plan, ca.plan]
        .into_iter()
        .fold(ss.plan, |left, right| {
            join(left, right, JoinType::Cross, vec![])
        });
    let input = filter(product, predicates);
    let schema = Schema::new(
        group_exprs
            .iter()
            .chain([&paid])
            .map(|e| {
                let field: Field = e.to_field(&input.schema()).unwrap();
                field.with_id(next_column_id())
            })
            .collect(),
    );
    let plan = LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs,
        aggr_exprs: vec![paid],
        grouping_sets: vec![],
        default_groups: vec![],
        schema,
    };
    let optimized = Optimizer::new()
        .optimize_with_stats(plan, Some(&sf100()))
        .unwrap();
    (find_aggregate(&optimized).unwrap().clone(), labels)
}

#[test]
fn q24_reduces_the_fact_by_its_store_before_widening() {
    for match_zip in [true, false] {
        let (ssales, labels) = q24_ssales(match_zip);
        let tree = ssales.display_tree();
        let rows = estimate_cardinality(&ssales, Some(&sf100())).est_rows;
        // Every output row is a returned sale of one of the filtered stores.
        assert!(rows <= 28_795_080., "{rows}\n{tree}");
        if match_zip {
            // The ZIP match leaves a few thousand rows (2,135 measured).
            assert!(rows <= 100_000., "{rows}\n{tree}");
        }
        let mut found = Vec::new();
        joins(&ssales, &labels, &mut found);
        let sides = |a: &'static str, b: &'static str| {
            found
                .iter()
                .any(|(left, right)| *left == BTreeSet::from([a]) && *right == BTreeSet::from([b]))
        };
        assert!(sides("store_sales", "store"), "{tree}");
        // A ZIP code repeats on both sides, so it must not connect them alone.
        assert!(!sides("store", "customer_address"), "{tree}");
        assert!(!sides("customer_address", "store"), "{tree}");
    }
}

#[test]
fn q24_uncertain_parquet_string_zip_avoids_bridge_expansion() {
    // Real SF100 Parquet footers omit distinct counts for Utf8 string columns like
    // `s_zip` and `ca_zip`, triggering `uncertain_join` on `s_zip = ca_zip`.
    let mut footers = sf100();
    footers.columns.remove("s_zip");
    footers.columns.remove("ca_zip");
    let ss = Table::new(
        "store_sales",
        &[
            "ss_item_sk",
            "ss_ticket_number",
            "ss_customer_sk",
            "ss_store_sk",
            "ss_net_paid",
        ],
    );
    let sr = Table::new("store_returns", &["sr_item_sk", "sr_ticket_number"]);
    let s = Table::new("store", &["s_store_sk", "s_zip", "s_market_id"]);
    let i = Table::new("item", &["i_item_sk", "i_color"]);
    let c = Table::new(
        "customer",
        &["c_customer_sk", "c_current_addr_sk", "c_birth_country"],
    );
    let ca = Table::new(
        "customer_address",
        &["ca_address_sk", "ca_zip", "ca_country"],
    );
    let upper = Expr::ScalarFunction {
        func: ScalarFunc::Upper,
        args: vec![ca.col("ca_country")],
        data_type: DataType::Utf8,
    };
    let predicates = vec![
        ss.col("ss_ticket_number").eq(sr.col("sr_ticket_number")),
        ss.col("ss_item_sk").eq(sr.col("sr_item_sk")),
        ss.col("ss_customer_sk").eq(c.col("c_customer_sk")),
        ss.col("ss_item_sk").eq(i.col("i_item_sk")),
        ss.col("ss_store_sk").eq(s.col("s_store_sk")),
        c.col("c_current_addr_sk").eq(ca.col("ca_address_sk")),
        s.col("s_zip").eq(ca.col("ca_zip")),
        binary(c.col("c_birth_country"), BinaryOp::NotEq, upper),
        s.col("s_market_id").eq(lit(8_i64)),
    ];
    let labels = vec![
        (ss.id(), "store_sales"),
        (sr.id(), "store_returns"),
        (s.id(), "store"),
        (i.id(), "item"),
        (c.id(), "customer"),
        (ca.id(), "customer_address"),
    ];
    let group_exprs = vec![i.col("i_color"), c.col("c_birth_country")];
    let paid = sum(ss.col("ss_net_paid"));
    let product = [sr.plan, s.plan, i.plan, c.plan, ca.plan]
        .into_iter()
        .fold(ss.plan, |left, right| {
            join(left, right, JoinType::Cross, vec![])
        });
    let input = filter(product, predicates);
    let schema = Schema::new(
        group_exprs
            .iter()
            .chain([&paid])
            .map(|e| {
                let field: Field = e.to_field(&input.schema()).unwrap();
                field.with_id(next_column_id())
            })
            .collect(),
    );
    let plan = LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs,
        aggr_exprs: vec![paid],
        grouping_sets: vec![],
        default_groups: vec![],
        schema,
    };
    let optimized = Optimizer::new()
        .optimize_with_stats(plan, Some(&footers))
        .unwrap();
    let ssales = find_aggregate(&optimized).unwrap();
    let tree = ssales.display_tree();
    let mut found = Vec::new();
    joins(ssales, &labels, &mut found);
    let has_pair = |a: &'static str, b: &'static str| {
        found
            .iter()
            .any(|(left, right)| *left == BTreeSet::from([a]) && *right == BTreeSet::from([b]))
    };
    assert!(
        has_pair("store_sales", "store"),
        "store_sales must reduce directly against store:\n{tree}"
    );
    assert!(
        !has_pair("store", "customer_address") && !has_pair("customer_address", "store"),
        "uncertain M:N zip bridge must not connect store and customer_address alone:\n{tree}"
    );
}

#[test]
fn q72_probes_inventory_with_the_reduced_catalog_sales() {
    let cs = Table::new(
        "catalog_sales",
        &[
            "cs_item_sk",
            "cs_order_number",
            "cs_sold_date_sk",
            "cs_ship_date_sk",
            "cs_bill_cdemo_sk",
            "cs_bill_hdemo_sk",
            "cs_promo_sk",
            "cs_quantity",
        ],
    );
    let inv = Table::new(
        "inventory",
        &[
            "inv_item_sk",
            "inv_date_sk",
            "inv_warehouse_sk",
            "inv_quantity_on_hand",
        ],
    );
    let w = Table::new("warehouse", &["w_warehouse_sk"]);
    let i = Table::new("item", &["i_item_sk"]);
    let cd = Table::new(
        "customer_demographics",
        &["cd_demo_sk", "cd_marital_status"],
    );
    let hd = Table::new(
        "household_demographics",
        &["hd_demo_sk", "hd_buy_potential"],
    );
    let d1 = Table::new("date_dim", &["d_date_sk", "d_week_seq", "d_year", "d_date"]);
    let d2 = Table::new("date_dim", &["d_date_sk", "d_week_seq"]);
    let d3 = Table::new("date_dim", &["d_date_sk", "d_date"]);
    let promo = Table::new("promotion", &["p_promo_sk"]);
    let cr = Table::new("catalog_returns", &["cr_item_sk", "cr_order_number"]);
    let labels = [
        (cs.id(), "catalog_sales"),
        (inv.id(), "inventory"),
        (cd.id(), "customer_demographics"),
        (hd.id(), "household_demographics"),
        (d1.id(), "d1"),
        (d2.id(), "d2"),
    ];
    let predicates = vec![
        d1.col("d_week_seq").eq(d2.col("d_week_seq")),
        binary(
            inv.col("inv_quantity_on_hand"),
            BinaryOp::Lt,
            cs.col("cs_quantity"),
        ),
        binary(
            d3.col("d_date"),
            BinaryOp::Gt,
            binary(d1.col("d_date"), BinaryOp::Add, lit(5_i64)),
        ),
        hd.col("hd_buy_potential").eq(lit(">10000")),
        d1.col("d_year").eq(lit(1999_i64)),
        cd.col("cd_marital_status").eq(lit("D")),
    ];
    let inner = [
        (
            &inv.plan,
            vec![(cs.col("cs_item_sk"), inv.col("inv_item_sk"))],
        ),
        (
            &w.plan,
            vec![(inv.col("inv_warehouse_sk"), w.col("w_warehouse_sk"))],
        ),
        (&i.plan, vec![(cs.col("cs_item_sk"), i.col("i_item_sk"))]),
        (
            &cd.plan,
            vec![(cs.col("cs_bill_cdemo_sk"), cd.col("cd_demo_sk"))],
        ),
        (
            &hd.plan,
            vec![(cs.col("cs_bill_hdemo_sk"), hd.col("hd_demo_sk"))],
        ),
        (
            &d1.plan,
            vec![(cs.col("cs_sold_date_sk"), d1.col("d_date_sk"))],
        ),
        (
            &d2.plan,
            vec![(inv.col("inv_date_sk"), d2.col("d_date_sk"))],
        ),
        (
            &d3.plan,
            vec![(cs.col("cs_ship_date_sk"), d3.col("d_date_sk"))],
        ),
    ];
    let mut plan = inner
        .into_iter()
        .fold(cs.plan.clone(), |left, (right, on)| {
            join(left, right.clone(), JoinType::Inner, on)
        });
    plan = join(
        plan,
        promo.plan.clone(),
        JoinType::Left,
        vec![(cs.col("cs_promo_sk"), promo.col("p_promo_sk"))],
    );
    plan = join(
        plan,
        cr.plan.clone(),
        JoinType::Left,
        vec![
            (cs.col("cs_item_sk"), cr.col("cr_item_sk")),
            (cs.col("cs_order_number"), cr.col("cr_order_number")),
        ],
    );
    let optimized = Optimizer::new()
        .optimize_with_stats(filter(plan, predicates), Some(&sf100()))
        .unwrap();
    let tree = optimized.display_tree();
    let mut found = Vec::new();
    joins(&optimized, &labels, &mut found);
    // The join where the two facts meet.
    let (left, right) = found
        .iter()
        .find(|(left, right)| {
            (left.contains("inventory") && right.contains("catalog_sales"))
                || (right.contains("inventory") && left.contains("catalog_sales"))
        })
        .unwrap();
    assert!(left.contains("inventory"), "inventory must probe:\n{tree}");
    for dimension in ["household_demographics", "customer_demographics", "d1"] {
        assert!(
            right.contains(dimension),
            "{dimension} must reduce the build side:\n{tree}"
        );
    }
    // No join anywhere builds on the inventory.
    assert!(
        found.iter().all(|(_, right)| !right.contains("inventory")),
        "{tree}"
    );
}

#[test]
fn keys_reaching_separate_relations_filter_independently() {
    let t = |name, columns: &[&str]| Table::new(name, columns);
    let sales = t("store_sales", &["ss_customer_sk", "ss_store_sk"]);
    let store = t("store", &["s_store_sk", "s_zip"]);
    let customer = t("customer", &["c_customer_sk", "c_current_addr_sk"]);
    let address = t("customer_address", &["ca_address_sk", "ca_zip"]);
    let stats = sf100();
    let estimate = |keys: Vec<(Expr, Expr)>| {
        let left = join(
            join(
                sales.plan.clone(),
                store.plan.clone(),
                JoinType::Inner,
                vec![(sales.col("ss_store_sk"), store.col("s_store_sk"))],
            ),
            customer.plan.clone(),
            JoinType::Inner,
            vec![(sales.col("ss_customer_sk"), customer.col("c_customer_sk"))],
        );
        let plan = join(left, address.plan.clone(), JoinType::Inner, keys);
        estimate_cardinality(&plan, Some(&stats)).est_rows
    };
    let by_address = (
        customer.col("c_current_addr_sk"),
        address.col("ca_address_sk"),
    );
    let by_zip = (store.col("s_zip"), address.col("ca_zip"));
    let one = estimate(vec![by_address.clone()]);
    let both = estimate(vec![by_address, by_zip]);
    assert!(both * 1_000. < one, "{both} vs {one}");

    // Two names for a value already equated below restate one predicate.
    let key = |name| t(name, &["ss_item_sk"]);
    let (a, b, c) = (
        key("store_sales"),
        key("store_returns"),
        t("item", &["i_item_sk", "cs_item_sk"]),
    );
    let pair = join(
        a.plan.clone(),
        b.plan.clone(),
        JoinType::Inner,
        vec![(a.col("ss_item_sk"), b.col("ss_item_sk"))],
    );
    let with = |keys| {
        let plan = join(pair.clone(), c.plan.clone(), JoinType::Inner, keys);
        estimate_cardinality(&plan, Some(&stats)).est_rows
    };
    let first = (a.col("ss_item_sk"), c.col("i_item_sk"));
    let second = (b.col("ss_item_sk"), c.col("cs_item_sk"));
    let one = with(vec![first.clone()]);
    let both = with(vec![first, second]);
    assert!(both * 2. > one, "{both} vs {one}");
}
