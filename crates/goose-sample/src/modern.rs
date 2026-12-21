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

use goose_ir::DataType;
use goose_ir::IrError;
use goose_ir::VariantBuilder;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBuffer;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use super::SampleDataset;
use super::random;

pub(super) const TELEMETRY_TABLES: &[&str] = &["users", "sessions", "events"];
pub(super) const MARKET_TABLES: &[&str] = &["instruments", "quotes", "trades"];

const USERS_TAG: u64 = 9;
const SESSIONS_TAG: u64 = 10;
const EVENTS_TAG: u64 = 11;
const INSTRUMENTS_TAG: u64 = 12;
const QUOTES_TAG: u64 = 13;
const TRADES_TAG: u64 = 14;

const USERS_AT_SCALE_ONE: u64 = 50_000;
const SESSIONS_AT_SCALE_ONE: u64 = 250_000;
const EVENTS_AT_SCALE_ONE: u64 = 1_000_000;
const INSTRUMENT_COUNT: u64 = 64;
const QUOTES_AT_SCALE_ONE: u64 = 1_000_000;
const TRADES_AT_SCALE_ONE: u64 = 250_000;

const DAY_MICROS: i64 = 86_400_000_000;
const EPOCH_MICROS: i64 = 1_767_225_600_000_000; // 2026-01-01 00:00:00 UTC
const QUOTE_INTERVAL_MICROS: i64 = 1_000;
const PRICE_PRECISION: u8 = 18;
const PRICE_SCALE: i8 = 4;
const PRICE: DataType = DataType::Decimal(PRICE_PRECISION, PRICE_SCALE);

const COUNTRIES: &[&str] = &["AU", "BR", "CA", "DE", "GB", "IN", "JP", "US"];
const DEVICES: &[&str] = &["desktop", "mobile", "tablet"];
const PLANS: &[&str] = &["basic", "plus", "team"];
const EVENT_TYPES: &[&str] = &["page_view", "api_request", "purchase"];
const ROUTES: &[&str] = &["/home", "/search", "/api/items", "/checkout"];
const STATUS_CODES: &[u16] = &[200, 200, 200, 200, 201, 304, 400, 404, 429, 500, 503];
const TAGS: &[&str] = &["public", "authenticated", "cached", "retry", "background"];
const VENUES: &[&str] = &["north", "south", "east", "west"];
const SIDES: &[&str] = &["buy", "sell"];

const USERS: &[(&str, DataType)] = &[
    ("user_id", DataType::Int64),
    ("signup_ts", DataType::TimestampMicros),
    ("country", DataType::Utf8),
    ("attributes", DataType::Variant),
];
const SESSIONS: &[(&str, DataType)] = &[
    ("session_id", DataType::Binary),
    ("user_id", DataType::Int64),
    ("session_start", DataType::TimestampMicros),
    ("duration_ms", DataType::UInt32),
    ("device", DataType::Utf8),
];
const EVENTS: &[(&str, DataType)] = &[
    ("event_id", DataType::Int64),
    ("session_id", DataType::Binary),
    ("event_ts", DataType::TimestampMicros),
    ("event_type", DataType::Utf8),
    ("status_code", DataType::UInt16),
    ("latency_ms", DataType::UInt32),
    ("payload", DataType::Variant),
];
const INSTRUMENTS: &[(&str, DataType)] = &[
    ("instrument_id", DataType::Int32),
    ("symbol", DataType::Utf8),
    ("venue", DataType::Utf8),
];
const QUOTES: &[(&str, DataType)] = &[
    ("quote_ts", DataType::TimestampMicros),
    ("instrument_id", DataType::Int32),
    ("bid", PRICE),
    ("ask", PRICE),
    ("bid_size", DataType::UInt32),
    ("ask_size", DataType::UInt32),
];
const TRADES: &[(&str, DataType)] = &[
    ("trade_ts", DataType::TimestampMicros),
    ("instrument_id", DataType::Int32),
    ("price", PRICE),
    ("quantity", DataType::UInt32),
    ("side", DataType::Utf8),
];

pub(super) fn columns(
    dataset: SampleDataset,
    table: &str,
) -> Option<&'static [(&'static str, DataType)]> {
    match (dataset, table) {
        (SampleDataset::Telemetry, "users") => Some(USERS),
        (SampleDataset::Telemetry, "sessions") => Some(SESSIONS),
        (SampleDataset::Telemetry, "events") => Some(EVENTS),
        (SampleDataset::Market, "instruments") => Some(INSTRUMENTS),
        (SampleDataset::Market, "quotes") => Some(QUOTES),
        (SampleDataset::Market, "trades") => Some(TRADES),
        _ => None,
    }
}

pub(super) fn row_count(dataset: SampleDataset, table: &str, sf: f64) -> u64 {
    match (dataset, table) {
        (SampleDataset::Telemetry, "users") => scaled(USERS_AT_SCALE_ONE, sf),
        (SampleDataset::Telemetry, "sessions") => scaled(SESSIONS_AT_SCALE_ONE, sf),
        (SampleDataset::Telemetry, "events") => scaled(EVENTS_AT_SCALE_ONE, sf),
        (SampleDataset::Market, "instruments") if sf > 0.0 => INSTRUMENT_COUNT,
        (SampleDataset::Market, "quotes") => scaled(QUOTES_AT_SCALE_ONE, sf),
        (SampleDataset::Market, "trades") => scaled(TRADES_AT_SCALE_ONE, sf),
        _ => 0,
    }
}

// Keep each populated dataset's parent tables nonempty at every positive scale.
fn scaled(count: u64, sf: f64) -> u64 {
    if sf == 0.0 {
        0
    } else {
        ((count as f64 * sf).round() as u64).max(1)
    }
}

macro_rules! primitive {
    ($variant:ident, $rows:expr, $value:expr) => {
        FlatVector::$variant {
            values: fixed_values($rows, $value),
            nulls: None,
        }
    };
}

fn fixed_values<T: Copy + Default + Send + Sync + 'static>(
    rows: Range<u64>,
    mut value: impl FnMut(u64) -> T,
) -> AlignedBuffer<T> {
    let mut out = MutableBuffer::with_capacity((rows.end - rows.start) as usize);
    for row in rows {
        out.push(value(row));
    }
    out.freeze()
}

fn pick<T: Copy>(items: &[T], hash: u64) -> T {
    items[(hash % items.len() as u64) as usize]
}

fn strings(
    rows: Range<u64>,
    value: impl Fn(u64) -> &'static str,
) -> exn::Result<FlatVector, IoError> {
    let mut out = StringViewBuilder::with_capacity((rows.end - rows.start) as usize);
    for row in rows {
        out.try_append_str(value(row))
            .map_err(IoError::from_vector)?;
    }
    Ok(out.finish())
}

fn session_ids(
    seed: u64,
    rows: Range<u64>,
    session: impl Fn(u64) -> u64,
) -> exn::Result<FlatVector, IoError> {
    let len = (rows.end - rows.start) as usize;
    let mut out = BinaryViewBuilder::with_capacity_and_bytes(len, len.saturating_mul(16));
    let mut id = [0; 16];
    for row in rows {
        let index = session(row);
        id[..8].copy_from_slice(&random(seed, SESSIONS_TAG, index, 0).to_le_bytes());
        id[8..].copy_from_slice(&index.to_le_bytes());
        out.try_append(&id).map_err(IoError::from_vector)?;
    }
    Ok(out.finish())
}

fn variants(
    rows: Range<u64>,
    mut build: impl FnMut(u64, &mut VariantBuilder) -> Result<(), IrError>,
) -> exn::Result<FlatVector, IoError> {
    let mut scratch = VariantBuilder::new();
    let mut out = VariantVectorBuilder::with_capacity((rows.end - rows.start) as usize);
    for row in rows {
        build(row, &mut scratch).map_err(IoError::from)?;
        out.try_append_builder(&mut scratch)
            .map_err(IoError::from_vector)?;
    }
    Ok(out.finish())
}

fn user_attributes(seed: u64, row: u64, out: &mut VariantBuilder) -> Result<(), IrError> {
    out.begin_object();
    out.add_string("plan")?;
    out.add_string(pick(PLANS, random(seed, USERS_TAG, row, 3)))?;
    out.add_string("verified")?;
    out.add_bool(!random(seed, USERS_TAG, row, 4).is_multiple_of(5));
    out.end_object()
}

fn status_code(seed: u64, row: u64) -> u16 {
    pick(STATUS_CODES, random(seed, EVENTS_TAG, row, 4))
}

fn event_payload(seed: u64, row: u64, out: &mut VariantBuilder) -> Result<(), IrError> {
    let route = pick(ROUTES, random(seed, EVENTS_TAG, row, 6));
    out.begin_object();

    out.add_string("request")?;
    out.begin_object();
    out.add_string("route")?;
    out.add_string(route)?;
    out.add_string("method")?;
    out.add_string(if route == "/checkout" { "POST" } else { "GET" })?;
    out.end_object()?;

    out.add_string("response")?;
    out.begin_object();
    out.add_string("bytes")?;
    out.add_u64(128 + random(seed, EVENTS_TAG, row, 7) % 65_536);
    out.add_string("status")?;
    out.add_u64(u64::from(status_code(seed, row)));
    out.end_object()?;

    out.add_string("tags")?;
    out.begin_array();
    let tag = (random(seed, EVENTS_TAG, row, 8) % TAGS.len() as u64) as usize;
    let next_tag = (tag + 1) % TAGS.len();
    out.add_string(TAGS[tag])?;
    out.add_string(TAGS[next_tag])?;
    out.end_array()?;

    out.end_object()
}

fn session_start(seed: u64, row: u64) -> i64 {
    EPOCH_MICROS + row as i64 * 250_000 + (random(seed, SESSIONS_TAG, row, 2) % 250_000) as i64
}

fn duration(seed: u64, row: u64) -> u32 {
    1_000 + (random(seed, SESSIONS_TAG, row, 3) % 1_200_000) as u32
}

fn event_time(seed: u64, row: u64, session: u64) -> i64 {
    let elapsed_ms = random(seed, EVENTS_TAG, row, 2) % u64::from(duration(seed, session));
    session_start(seed, session) + elapsed_ms as i64 * 1_000
}

fn quote_time(row: u64) -> i64 {
    EPOCH_MICROS + row as i64 * QUOTE_INTERVAL_MICROS
}

fn quote_prices(seed: u64, row: u64) -> (i128, i128) {
    let instrument = row % INSTRUMENT_COUNT;
    let base = 150_000 + random(seed, INSTRUMENTS_TAG, instrument, 3) % 3_000_000;
    let bid = base + random(seed, QUOTES_TAG, row, 2) % 2_000;
    let ask = bid + 1 + random(seed, QUOTES_TAG, row, 3) % 50;
    (i128::from(bid), i128::from(ask))
}

fn trade_side(seed: u64, row: u64) -> usize {
    (random(seed, TRADES_TAG, row, 4) % SIDES.len() as u64) as usize
}

fn trade_position(row: u64, quotes: u64, trades: u64) -> u64 {
    // Start after the first quote of every represented instrument. Space trades across
    // the rest of the quote stream, keeping their timestamps strictly increasing.
    let first = quotes.min(INSTRUMENT_COUNT) - 1;
    let span = u128::from((quotes - first).max(trades));
    let offset = u128::from(row) * span / u128::from(trades);
    first + offset as u64
}

fn trade_instrument(seed: u64, row: u64, quotes: u64) -> u64 {
    let active_instruments = quotes.min(INSTRUMENT_COUNT);
    random(seed, TRADES_TAG, row, 1) % active_instruments
}

fn trade_price(seed: u64, row: u64, quotes: u64, trades: u64) -> i128 {
    let last_quote = trade_position(row, quotes, trades).min(quotes - 1);
    let instrument = trade_instrument(seed, row, quotes);
    let distance = (last_quote + INSTRUMENT_COUNT - instrument) % INSTRUMENT_COUNT;
    let (bid, ask) = quote_prices(seed, last_quote - distance);
    if trade_side(seed, row) == 0 { ask } else { bid }
}

fn prices(rows: Range<u64>, value: impl Fn(u64) -> i128) -> FlatVector {
    FlatVector::Decimal128 {
        values: fixed_values(rows, value),
        precision: PRICE_PRECISION,
        scale: PRICE_SCALE,
        nulls: None,
    }
}

pub(super) fn column(
    dataset: SampleDataset,
    table: &str,
    index: usize,
    sf: f64,
    seed: u64,
    start: u64,
    len: usize,
) -> exn::Result<Vector, IoError> {
    let rows = start..start + len as u64;
    let value = match (dataset, table) {
        (SampleDataset::Telemetry, "users") => users(index, seed, rows)?,
        (SampleDataset::Telemetry, "sessions") => sessions(index, sf, seed, rows)?,
        (SampleDataset::Telemetry, "events") => events(index, sf, seed, rows)?,
        (SampleDataset::Market, "instruments") => instruments(index, seed, rows)?,
        (SampleDataset::Market, "quotes") => quotes(index, seed, rows)?,
        (SampleDataset::Market, "trades") => trades(index, sf, seed, rows)?,
        _ => exn::bail!(IoError::table_not_found(format!(
            "Unknown sample table '{table}'"
        ))),
    };
    Ok(Vector::Flat(value))
}

fn invalid_column(table: &str, index: usize) -> IoError {
    IoError::data_corruption(format!(
        "Invalid column index {index} for sample table '{table}'"
    ))
}

fn users(index: usize, seed: u64, rows: Range<u64>) -> exn::Result<FlatVector, IoError> {
    Ok(match index {
        0 => primitive!(Int64, rows, |row| row as i64 + 1),
        1 => primitive!(TimestampMicros, rows, |row| {
            EPOCH_MICROS - 1 - (random(seed, USERS_TAG, row, 1) % (365 * DAY_MICROS) as u64) as i64
        }),
        2 => strings(rows, |row| pick(COUNTRIES, random(seed, USERS_TAG, row, 2)))?,
        3 => variants(rows, |row, out| user_attributes(seed, row, out))?,
        _ => exn::bail!(invalid_column("users", index)),
    })
}

fn sessions(
    index: usize,
    sf: f64,
    seed: u64,
    rows: Range<u64>,
) -> exn::Result<FlatVector, IoError> {
    Ok(match index {
        0 => session_ids(seed, rows, |row| row)?,
        1 => {
            let users = scaled(USERS_AT_SCALE_ONE, sf);
            primitive!(Int64, rows, |row| {
                (random(seed, SESSIONS_TAG, row, 1) % users) as i64 + 1
            })
        }
        2 => primitive!(TimestampMicros, rows, |row| session_start(seed, row)),
        3 => primitive!(UInt32, rows, |row| duration(seed, row)),
        4 => strings(rows, |row| {
            pick(DEVICES, random(seed, SESSIONS_TAG, row, 4))
        })?,
        _ => exn::bail!(invalid_column("sessions", index)),
    })
}

fn events(index: usize, sf: f64, seed: u64, rows: Range<u64>) -> exn::Result<FlatVector, IoError> {
    let sessions = scaled(SESSIONS_AT_SCALE_ONE, sf);
    Ok(match index {
        0 => primitive!(Int64, rows, |row| row as i64 + 1),
        1 => session_ids(seed, rows, |row| row % sessions)?,
        2 => primitive!(TimestampMicros, rows, |row| event_time(
            seed,
            row,
            row % sessions
        )),
        3 => strings(rows, |row| {
            pick(EVENT_TYPES, random(seed, EVENTS_TAG, row, 3))
        })?,
        4 => primitive!(UInt16, rows, |row| status_code(seed, row)),
        5 => primitive!(UInt32, rows, |row| 1
            + (random(seed, EVENTS_TAG, row, 5) % 2_000) as u32),
        6 => variants(rows, |row, out| event_payload(seed, row, out))?,
        _ => exn::bail!(invalid_column("events", index)),
    })
}

fn instruments(index: usize, seed: u64, rows: Range<u64>) -> exn::Result<FlatVector, IoError> {
    Ok(match index {
        0 => primitive!(Int32, rows, |row| row as i32 + 1),
        1 => {
            let mut out = StringViewBuilder::with_capacity((rows.end - rows.start) as usize);
            for row in rows {
                let prefix = b'A' + (row / 10) as u8;
                let digit = b'0' + (row % 10) as u8;
                let bytes = [b'B', b'R', prefix, digit];
                let symbol = std::str::from_utf8(&bytes).expect("ASCII instrument symbol");
                out.try_append_str(symbol).map_err(IoError::from_vector)?;
            }
            out.finish()
        }
        2 => strings(rows, |row| {
            pick(VENUES, random(seed, INSTRUMENTS_TAG, row, 2))
        })?,
        _ => exn::bail!(invalid_column("instruments", index)),
    })
}

fn quotes(index: usize, seed: u64, rows: Range<u64>) -> exn::Result<FlatVector, IoError> {
    Ok(match index {
        0 => primitive!(TimestampMicros, rows, quote_time),
        1 => primitive!(Int32, rows, |row| (row % INSTRUMENT_COUNT) as i32 + 1),
        2 => prices(rows, |row| quote_prices(seed, row).0),
        3 => prices(rows, |row| quote_prices(seed, row).1),
        4 => primitive!(UInt32, rows, |row| 1
            + (random(seed, QUOTES_TAG, row, 4) % 10_000) as u32),
        5 => primitive!(UInt32, rows, |row| 1
            + (random(seed, QUOTES_TAG, row, 5) % 10_000) as u32),
        _ => exn::bail!(invalid_column("quotes", index)),
    })
}

fn trades(index: usize, sf: f64, seed: u64, rows: Range<u64>) -> exn::Result<FlatVector, IoError> {
    let quotes = scaled(QUOTES_AT_SCALE_ONE, sf);
    let trades = scaled(TRADES_AT_SCALE_ONE, sf);
    Ok(match index {
        0 => primitive!(TimestampMicros, rows, |row| {
            quote_time(trade_position(row, quotes, trades)) + QUOTE_INTERVAL_MICROS / 2
        }),
        1 => primitive!(Int32, rows, |row| trade_instrument(seed, row, quotes)
            as i32
            + 1),
        2 => prices(rows, |row| trade_price(seed, row, quotes, trades)),
        3 => primitive!(UInt32, rows, |row| 1
            + (random(seed, TRADES_TAG, row, 3) % 1_000) as u32),
        4 => strings(rows, |row| SIDES[trade_side(seed, row)])?,
        _ => exn::bail!(invalid_column("trades", index)),
    })
}

pub(super) const TELEMETRY_QUERIES: &[(&str, &str)] = &[
    (
        "Request latency by country and device",
        "SELECT u.country, s.device, COUNT(*) AS requests, MAX(e.latency_ms) AS max_latency_ms
         FROM events e
         JOIN sessions s ON e.session_id = s.session_id
         JOIN users u ON s.user_id = u.user_id
         GROUP BY u.country, s.device
         ORDER BY u.country, s.device",
    ),
    (
        "Response bytes by route",
        "SELECT CAST(payload['request']['route'] AS VARCHAR) AS route,
                 SUM(CAST(payload['response']['bytes'] AS BIGINT)) AS response_bytes
         FROM events WHERE status_code < 500
         GROUP BY CAST(payload['request']['route'] AS VARCHAR)
         ORDER BY route",
    ),
    (
        "Most common event tags",
        "SELECT CAST(t.tag AS VARCHAR) AS tag, COUNT(*) AS events
         FROM events CROSS JOIN UNNEST(payload['tags']) AS t(tag)
         GROUP BY CAST(t.tag AS VARCHAR)
         ORDER BY events DESC, tag",
    ),
    (
        "Total latency by device and event type",
        "SELECT *
         FROM (SELECT s.device, e.event_type, e.latency_ms
               FROM sessions s JOIN events e ON s.session_id = e.session_id) AS activity
         PIVOT (SUM(latency_ms) FOR event_type IN ('page_view', 'api_request', 'purchase'))
         ORDER BY device",
    ),
];

pub(super) const MARKET_QUERIES: &[(&str, &str)] = &[
    (
        "Trades and the latest preceding bid and ask",
        "SELECT t.trade_ts, t.instrument_id, t.price, q.bid, q.ask
         FROM trades t LEFT ASOF JOIN quotes q
         ON t.instrument_id = q.instrument_id AND t.trade_ts >= q.quote_ts
         ORDER BY t.trade_ts LIMIT 25",
    ),
    (
        "Rolling five-trade volume",
        "SELECT instrument_id, trade_ts, quantity,
                 SUM(quantity) OVER (PARTITION BY instrument_id ORDER BY trade_ts
                                     ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS rolling_quantity
         FROM trades
         ORDER BY instrument_id, trade_ts LIMIT 100",
    ),
    (
        "Latest quote per instrument",
        "SELECT instrument_id, quote_ts, bid, ask
         FROM quotes
         QUALIFY ROW_NUMBER() OVER (PARTITION BY instrument_id ORDER BY quote_ts DESC) = 1
         ORDER BY instrument_id",
    ),
    (
        "Trading volume and weighted price by symbol",
        "SELECT i.symbol, COUNT(*) AS trades, SUM(t.quantity) AS volume,
                 SUM(t.price * CAST(t.quantity AS DECIMAL(10, 0))) /
                     SUM(CAST(t.quantity AS DECIMAL(10, 0))) AS weighted_price
         FROM trades t JOIN instruments i ON t.instrument_id = i.instrument_id
         GROUP BY i.symbol
         ORDER BY volume DESC, i.symbol",
    ),
];
