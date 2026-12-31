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

mod compact;
mod deletion_vector;
mod directory_catalog;
mod manifest;
mod partition;
mod reader;
mod reader_goose;
mod reader_partition;
mod rest_client;
mod writer;

pub(super) mod test_ocf {
    pub(super) fn write_varint(out: &mut Vec<u8>, v: i64) {
        let mut x = ((v as u64) << 1) ^ ((v >> 63) as u64);
        while x >= 0x80 {
            out.push((x as u8) | 0x80);
            x >>= 7;
        }
        out.push(x as u8);
    }

    pub(super) fn write_avro_bytes(out: &mut Vec<u8>, b: &[u8]) {
        write_varint(out, b.len() as i64);
        out.extend_from_slice(b);
    }

    pub(super) fn write_test_ocf(
        schema: &str,
        meta: &[(&str, &[u8])],
        count: i64,
        body: &[u8],
    ) -> Vec<u8> {
        let marker = *b"0123456789abcdef";
        let mut out = b"Obj\x01".to_vec();
        write_varint(&mut out, 1 + meta.len() as i64);
        write_avro_bytes(&mut out, b"avro.schema");
        write_avro_bytes(&mut out, schema.as_bytes());
        for (k, v) in meta {
            write_avro_bytes(&mut out, k.as_bytes());
            write_avro_bytes(&mut out, v);
        }
        write_varint(&mut out, 0);
        out.extend_from_slice(&marker);
        if count > 0 {
            write_varint(&mut out, count);
            write_avro_bytes(&mut out, body);
            out.extend_from_slice(&marker);
        }
        out
    }
}
