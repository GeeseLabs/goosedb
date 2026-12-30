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

use goose_distributed::protocol::WireMessage;
use goose_exec::test_utils::metrics::shuffle::*;

#[test]
fn detail_limits_preserve_totals_through_wire_and_merge() {
    let mut combined = ShuffleProfile::default();
    for sender in 0..3 {
        let recorder = ShuffleRecorder::default();
        for exchange in 0..40 {
            for receiver in 0..20 {
                let peer = recorder.peer(ShuffleEdge {
                    exchange,
                    sender: Some(sender),
                    receiver: Some(receiver),
                });
                record(&peer, &[(ShuffleMetric::SentWireBytes, 100)]);
            }
        }
        let snapshot = recorder.snapshot();
        assert!(snapshot.edges.len() <= MAX_PEERS);
        let wire = WireMessage::ShuffleProfile {
            instance_id: 3,
            active_tasks: 0,
            edges: snapshot,
        }
        .encode();
        assert!(wire.len() < 1 << 20);
        let WireMessage::ShuffleProfile { edges, .. } = WireMessage::decode(&wire).unwrap() else {
            panic!("profile")
        };
        merge(&mut combined, &edges);
    }
    assert!(combined.edges.len() <= MAX_PEERS);
    assert!(combined.omitted_edges.is_estimate());
    assert!(combined.omitted_edges.count() > 0);
    let sum: u64 = combined
        .edges
        .values()
        .map(|v| v[&ShuffleMetric::SentWireBytes])
        .sum();
    assert_eq!(
        sum + combined.omitted[&ShuffleMetric::SentWireBytes],
        3 * 40 * 20 * 100
    );
}
