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

use std::io::BufReader;

use api::mcp::LineRead;
use api::mcp::read_bounded_line;
use goose_cli::test_utils as api;

#[test]
fn read_bounded_line_caps_oversized_frames_and_recovers_on_next_line() {
    let input = b"ok\n12345678\n123456789abcdef\nafter\n";
    let mut reader = BufReader::with_capacity(4, &input[..]);

    assert_eq!(
        read_bounded_line(&mut reader, 8).unwrap(),
        LineRead::Line(b"ok".to_vec())
    );
    // Exact limit (8 bytes excluding trailing newline) still succeeds.
    assert_eq!(
        read_bounded_line(&mut reader, 8).unwrap(),
        LineRead::Line(b"12345678".to_vec())
    );
    // Over-limit line is drained completely to the delimiter so the next frame stays aligned.
    assert_eq!(
        read_bounded_line(&mut reader, 8).unwrap(),
        LineRead::TooLong
    );
    assert_eq!(
        read_bounded_line(&mut reader, 8).unwrap(),
        LineRead::Line(b"after".to_vec())
    );
    assert_eq!(read_bounded_line(&mut reader, 8).unwrap(), LineRead::Eof);

    // Over-limit line terminated by EOF without newline also returns TooLong then Eof.
    let mut eof_reader = BufReader::with_capacity(4, &b"123456789"[..]);
    assert_eq!(
        read_bounded_line(&mut eof_reader, 8).unwrap(),
        LineRead::TooLong
    );
    assert_eq!(
        read_bounded_line(&mut eof_reader, 8).unwrap(),
        LineRead::Eof
    );
}
