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

use std::ffi::CStr;

use goose_io::IoError;
use goose_io::arrow_ffi::ArrowArray;
use goose_io::arrow_ffi::export_arrow_stream_from_iter;
use goose_ir::ErrorCode;
use goose_ir::Schema;

#[test]
fn deferred_errors_keep_stream_identity() {
    let streams = [ErrorCode::Overflow, ErrorCode::Cancelled].map(|code| {
        let error = IoError::new(code, "same message");
        let mut stream =
            export_arrow_stream_from_iter(Schema::empty(), std::iter::once(Err(error.into())));
        // SAFETY: the stream owns its callback and the output is empty.
        let rc = unsafe { stream.get_next.unwrap()(&mut stream, &mut ArrowArray::empty()) };
        assert_ne!(rc, 0);
        (stream, code)
    });
    for (mut stream, code) in streams {
        // SAFETY: the failed stream keeps its diagnostic alive until release.
        let text = unsafe { CStr::from_ptr(stream.get_last_error.unwrap()(&mut stream)) };
        let report: serde_json::Value =
            serde_json::from_str(text.to_str().unwrap().strip_prefix("GooseError:").unwrap())
                .unwrap();
        assert_eq!(report["error_code"], code.as_str());
        assert_eq!(report["error"], "same message");
    }
}
