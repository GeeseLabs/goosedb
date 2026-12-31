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

use goose_lakehouse::iceberg::deletion_vector::*;
use roaring::RoaringTreemap;

#[test]
fn roaring_array_bitmap_and_high_keys_round_trip_with_required_crc() {
    let positions: Vec<_> = (0..4200u64)
        .chain([65_536, 65_537, 1u64 << 32, i64::MAX as u64])
        .collect();
    let bytes = encode_deletion_vector_v1(&positions).unwrap();
    assert!(encode_deletion_vector_v1(&[u64::MAX]).is_err());
    let decoded = decode_deletion_vector_v1(&bytes).unwrap();
    let expected: RoaringTreemap = positions.into_iter().collect();
    assert_eq!(decoded, expected);
    assert!(decode_deletion_vector_v1(&bytes[..bytes.len() - 4]).is_err());
    let mut corrupted = bytes.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    assert!(
        decode_deletion_vector_v1(&corrupted)
            .unwrap_err()
            .message
            .contains("CRC32")
    );
    let mut extended = bytes;
    extended.push(0);
    assert!(decode_deletion_vector_v1(&extended).is_err());
}

#[test]
fn puffin_rewrite_replaces_the_previous_file_atomically() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let path = dir.join("data").join("deletes.puffin");
    let first = write_puffin_deletion_vectors(&path, 1, 1, &[("a".into(), vec![3, 1])]).unwrap();
    let dv = &first[0];
    let read = |dv: &WrittenDeletionVector| {
        read_puffin_deletion_vector(&path, dv.content_offset, dv.content_size_in_bytes).unwrap()
    };
    assert_eq!(read(dv), [1u64, 3].into_iter().collect());
    // A rejected rewrite leaves the published file intact.
    assert!(write_puffin_deletion_vectors(&path, 2, 2, &[("b".into(), vec![u64::MAX])]).is_err());
    assert_eq!(read(dv), [1u64, 3].into_iter().collect());
    let second =
        write_puffin_deletion_vectors(&path, 2, 2, &[("b".into(), vec![7, 8, 9])]).unwrap();
    assert_eq!(read(&second[0]), [7u64, 8, 9].into_iter().collect());
    let names: Vec<_> = std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, [std::ffi::OsString::from("deletes.puffin")]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn puffin_writer_accepts_a_bare_relative_file_name() {
    // A bare name has an empty parent; it must resolve to the working directory
    // instead of failing to create a directory named "".
    struct RemoveOnDrop<'a>(&'a Path);
    impl Drop for RemoveOnDrop<'_> {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(self.0);
        }
    }

    let name = format!(".{}-deletes.puffin", goose_io::new_run_id());
    let path = Path::new(&name);
    // Removes the file from the working directory even if a step below panics.
    let _cleanup = RemoveOnDrop(path);
    let written = write_puffin_deletion_vectors(path, 1, 1, &[("a".into(), vec![4, 2])]);
    let read = written.as_ref().map(|dvs| {
        read_puffin_deletion_vector(path, dvs[0].content_offset, dvs[0].content_size_in_bytes)
    });
    let expected: RoaringTreemap = [2u64, 4].into_iter().collect();
    assert_eq!(read.unwrap().unwrap(), expected);
}

#[test]
fn roaring_reads_a_portable_run_container() {
    const ROARING_COOKIE_WITH_RUNS: u32 = 12347;
    const DV_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
    let mut bitmap = ROARING_COOKIE_WITH_RUNS.to_le_bytes().to_vec();
    bitmap.push(1); // one run container, no offsets
    bitmap.extend_from_slice(&0u16.to_le_bytes()); // key
    bitmap.extend_from_slice(&2u16.to_le_bytes()); // cardinality minus one
    bitmap.extend_from_slice(&1u16.to_le_bytes()); // one run
    bitmap.extend_from_slice(&50u16.to_le_bytes()); // starts at row 50
    bitmap.extend_from_slice(&2u16.to_le_bytes()); // covers three positions

    let mut payload = DV_MAGIC.to_vec();
    payload.extend_from_slice(&1u64.to_le_bytes()); // one high key
    payload.extend_from_slice(&0u32.to_le_bytes()); // high key = 0
    payload.extend_from_slice(&bitmap);
    let mut blob = (payload.len() as u32).to_be_bytes().to_vec();
    blob.extend_from_slice(&payload);
    blob.extend_from_slice(&crc32fast::hash(&payload).to_be_bytes());

    let decoded = decode_deletion_vector_v1(&blob).unwrap();
    let expected: RoaringTreemap = [50u64, 51, 52].into_iter().collect();
    assert_eq!(decoded, expected);

    let truncated_payload = &payload[..payload.len() - 1];
    let mut truncated = (truncated_payload.len() as u32).to_be_bytes().to_vec();
    truncated.extend_from_slice(truncated_payload);
    truncated.extend_from_slice(&crc32fast::hash(truncated_payload).to_be_bytes());
    assert!(decode_deletion_vector_v1(&truncated).is_err());
}
