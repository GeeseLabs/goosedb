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
use std::collections::HashSet;

use goose_ir::ScalarValue;
use goose_sample::DEFAULT_SAMPLE_SEED;
use goose_sample::SampleTableSource;
use goose_sample::*;
use goose_vector::IoMorsel;
use goose_vector::TableSource;

fn morsel_rows(source: &dyn TableSource, morsel: &IoMorsel, batch: usize) -> Vec<Vec<ScalarValue>> {
    source
        .read_morsel(morsel, batch)
        .unwrap()
        .into_iter()
        .flat_map(|batch| (0..batch.num_rows).map(move |i| batch.get_row(i)))
        .collect()
}

fn read(dataset: SampleDataset, table: &str, sf: f64) -> Vec<Vec<ScalarValue>> {
    let source = SampleTableSource::new(table, dataset, table, sf, DEFAULT_SAMPLE_SEED).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], usize::MAX))
        .unwrap();
    let rows: Vec<_> = morsels
        .iter()
        .flat_map(|morsel| morsel_rows(&source, morsel, 251))
        .collect();
    let encoded = source.encode_stage_source(&[]).unwrap().unwrap();
    let worker = goose_sample::decode_stage_source(table, &encoded).unwrap();
    let (splits, _) = worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 317))
        .unwrap();
    // Read each worker split independently in reverse order and compare with its
    // exact offset in the scan above, using another batch size.
    let mut end = rows.len();
    for split in splits.iter().rev() {
        let start = split.locality_key().unwrap().1 as usize;
        assert_eq!(start + split.estimated_rows(), end);
        let actual = morsel_rows(worker.as_ref(), split, 97);
        assert_eq!(actual, rows[start..end]);
        end = start;
    }
    assert_eq!(end, 0);
    rows
}

#[test]
fn telemetry_keeps_session_ids_timestamps_and_payloads_consistent() {
    const PLANS: &[&str] = &["basic", "plus", "team"];
    const ROUTES: &[&str] = &["/home", "/search", "/api/items", "/checkout"];
    const TAGS: &[&str] = &["public", "authenticated", "cached", "retry", "background"];
    use ScalarValue::Binary;
    use ScalarValue::Int64;
    use ScalarValue::TimestampMicros;
    use ScalarValue::UInt16;
    use ScalarValue::UInt32;
    use ScalarValue::Variant;

    for (sf, counts) in [
        (0.0, [0, 0, 0]),
        (0.000_002, [1, 1, 2]),
        (0.01, [500, 2_500, 10_000]),
    ] {
        let [users, sessions, events] =
            ["users", "sessions", "events"].map(|table| read(SampleDataset::Telemetry, table, sf));
        assert_eq!([users.len(), sessions.len(), events.len()], counts);
        let user_ids: HashSet<_> = users
            .iter()
            .map(|row| {
                let [Int64(user), TimestampMicros(_), _, Variant(attributes)] = row.as_slice()
                else {
                    panic!("unexpected telemetry user schema");
                };
                let plan = attributes.as_ref().get_field("plan").unwrap();
                assert!(PLANS.contains(&plan.as_str().unwrap()));
                *user
            })
            .collect();
        assert_eq!(user_ids.len(), users.len());
        let mut spans = HashMap::new();
        for row in &sessions {
            let [
                Binary(id),
                Int64(user),
                TimestampMicros(start),
                UInt32(duration),
                _,
            ] = row.as_slice()
            else {
                panic!("unexpected telemetry session schema");
            };
            assert_eq!(id.len(), 16);
            assert!(user_ids.contains(user));
            assert!(
                spans
                    .insert(id, (*start, *start + i64::from(*duration) * 1_000))
                    .is_none()
            );
        }
        for row in &events {
            let [
                Int64(_),
                Binary(id),
                TimestampMicros(ts),
                _,
                UInt16(status),
                UInt32(latency),
                Variant(payload),
            ] = row.as_slice()
            else {
                panic!("unexpected telemetry event schema");
            };
            let (start, end) = spans.get(id).expect("valid event session");
            assert!((*start..*end).contains(ts));
            assert!(*latency > 0);
            let content: serde_json::Value =
                serde_json::from_str(&payload.to_json_string()).unwrap();
            assert_eq!(
                content["response"]["status"].as_u64(),
                Some(u64::from(*status))
            );
            assert!(content["response"]["bytes"].as_u64().is_some());
            assert!(ROUTES.contains(&content["request"]["route"].as_str().unwrap()));
            let tags = content["tags"].as_array().unwrap();
            assert_eq!(tags.len(), 2);
            assert!(tags.iter().all(|tag| TAGS.contains(&tag.as_str().unwrap())));
        }
    }
}

#[test]
fn market_prices_follow_the_latest_matching_quote() {
    use ScalarValue::Decimal128;
    use ScalarValue::Int32;
    use ScalarValue::TimestampMicros;
    use ScalarValue::UInt32;
    use ScalarValue::Utf8;

    for (sf, counts) in [
        (0.0, [0, 0, 0]),
        (0.000_002, [64, 2, 1]),
        (0.01, [64, 10_000, 2_500]),
    ] {
        let [instruments, quotes, trades] =
            ["instruments", "quotes", "trades"].map(|table| read(SampleDataset::Market, table, sf));
        assert_eq!([instruments.len(), quotes.len(), trades.len()], counts);
        let instruments: HashSet<_> = instruments
            .iter()
            .map(|row| {
                let Int32(id) = row[0] else {
                    panic!("invalid instrument key")
                };
                id
            })
            .collect();
        let mut previous_quote = i64::MIN;
        let quotes: Vec<_> = quotes
            .iter()
            .map(|row| {
                let [
                    TimestampMicros(ts),
                    Int32(id),
                    Decimal128(bid, 18, 4),
                    Decimal128(ask, 18, 4),
                    UInt32(bid_size),
                    UInt32(ask_size),
                ] = row.as_slice()
                else {
                    panic!("unexpected market quote schema");
                };
                assert!(instruments.contains(id));
                assert!(*ts > previous_quote);
                previous_quote = *ts;
                assert!(ask > bid && *bid_size > 0 && *ask_size > 0);
                (*ts, *id, *bid, *ask)
            })
            .collect();

        let mut quotes = quotes.into_iter().peekable();
        let mut prevailing = HashMap::new();
        let mut previous_trade = i64::MIN;
        for row in &trades {
            let [
                TimestampMicros(ts),
                Int32(id),
                Decimal128(price, 18, 4),
                UInt32(quantity),
                Utf8(side),
            ] = row.as_slice()
            else {
                panic!("unexpected market trade schema");
            };
            assert!(instruments.contains(id));
            assert!(*ts > previous_trade && *quantity > 0);
            previous_trade = *ts;
            while let Some((_, id, bid, ask)) = quotes.next_if(|quote| quote.0 <= *ts) {
                prevailing.insert(id, (bid, ask));
            }
            let (bid, ask) = prevailing.get(id).expect("matching prior quote");
            match side.as_str() {
                "buy" => assert_eq!(price, ask),
                "sell" => assert_eq!(price, bid),
                _ => panic!("invalid trade side"),
            }
        }
    }
}
