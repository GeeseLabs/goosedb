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

//! Apache Arrow C Data Interface (`ArrowSchema`, `ArrowArray`) and
//! C Stream Interface (`ArrowArrayStream`) export and import.
//!
//! - Zero-copy buffer export for flat primitive Goose vectors (`AlignedBuffer<T>` kept alive until
//!   the consumer invokes `ArrowArray::release`).
//! - Encodes `DataType::Variant` as UTF-8 JSON (`u`/`U`) carrying Arrow schema extension metadata
//!   `ARROW:extension:name = goose.variant_json` for Arrow C host applications, and decodes
//!   `goose.variant_json` columns back into `FlatVector::Variant` on import.
//! - Deterministic, leak-free `release` callbacks marking `release = None` after freeing resources.

use std::os::raw::c_char;
use std::os::raw::c_int;
use std::os::raw::c_void;
use std::ptr;

pub(crate) mod export;
mod import;
mod import_bytes;
mod import_nested;
mod import_schema;
mod raw;

pub use export::export_arrow_array;
pub use export::export_arrow_batch;
pub use export::export_arrow_schema;
pub use export::export_arrow_stream;
pub use export::export_arrow_stream_from_iter;
pub use import::ArrowTableArgument;
pub use import::import_arrow_batch;
pub use import::import_arrow_parameter_row;
pub use import::import_arrow_schema;
pub use import::import_arrow_stream;
pub use import::import_arrow_stream_checked;

pub const ARROW_FLAG_DICTIONARY_ORDERED: i64 = 1;
pub const ARROW_FLAG_NULLABLE: i64 = 2;
pub const ARROW_FLAG_MAP_KEYS_SORTED: i64 = 4;

/// Arrow schema extension metadata key & value used to round-trip Goose `Variant` columns
/// across the Apache Arrow C Data Interface.
pub const ARROW_EXTENSION_NAME_KEY: &str = "ARROW:extension:name";
pub const VARIANT_EXTENSION_NAME: &str = "goose.variant_json";

const ERRNO_EINVAL: c_int = 22;
pub(crate) const ERRNO_EIO: c_int = 5;

/// Official `#[repr(C)]` Apache Arrow C Data Interface schema descriptor.
#[repr(C)]
pub struct ArrowSchema {
    pub format: *const c_char,
    pub name: *const c_char,
    pub metadata: *const c_char,
    pub flags: i64,
    pub n_children: i64,
    pub children: *mut *mut ArrowSchema,
    pub dictionary: *mut ArrowSchema,
    release: Option<unsafe extern "C" fn(*mut ArrowSchema)>,
    private_data: *mut c_void,
}

impl ArrowSchema {
    pub const fn empty() -> Self {
        Self {
            format: ptr::null(),
            name: ptr::null(),
            metadata: ptr::null(),
            flags: 0,
            n_children: 0,
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: None,
            private_data: ptr::null_mut(),
        }
    }

    pub fn is_released(&self) -> bool {
        self.release.is_none()
    }
}

impl Default for ArrowSchema {
    fn default() -> Self {
        Self::empty()
    }
}

impl Drop for ArrowSchema {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: `self` is a valid initialized `ArrowSchema` whose `release` callback
            // frees its own owned resources and clears `self.release` per the Arrow C Data spec.
            unsafe { release(ptr::from_mut(self)) };
            self.release = None;
        }
    }
}

/// Official `#[repr(C)]` Apache Arrow C Data Interface array descriptor.
#[repr(C)]
pub struct ArrowArray {
    pub length: i64,
    pub null_count: i64,
    pub offset: i64,
    pub n_buffers: i64,
    pub n_children: i64,
    pub buffers: *mut *const c_void,
    pub children: *mut *mut ArrowArray,
    pub dictionary: *mut ArrowArray,
    release: Option<unsafe extern "C" fn(*mut ArrowArray)>,
    private_data: *mut c_void,
}

impl ArrowArray {
    /// # Safety
    /// The fixture transfers exclusive ownership of `private_data` to a matching
    /// callback that accepts this descriptor and marks it released.
    #[cfg(feature = "test-utils")]
    pub unsafe fn from_raw_for_test(
        release: unsafe extern "C" fn(*mut Self),
        private_data: *mut c_void,
    ) -> Self {
        Self {
            release: Some(release),
            private_data,
            ..Self::empty()
        }
    }

    pub const fn empty() -> Self {
        Self {
            length: 0,
            null_count: 0,
            offset: 0,
            n_buffers: 0,
            n_children: 0,
            buffers: ptr::null_mut(),
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: None,
            private_data: ptr::null_mut(),
        }
    }

    pub fn is_released(&self) -> bool {
        self.release.is_none()
    }
}

impl Default for ArrowArray {
    fn default() -> Self {
        Self::empty()
    }
}

impl Drop for ArrowArray {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: `self` is a valid initialized `ArrowArray` whose `release` callback
            // frees its own owned buffers/children and clears `self.release` per the Arrow C spec.
            unsafe { release(ptr::from_mut(self)) };
            self.release = None;
        }
    }
}

/// Official `#[repr(C)]` Apache Arrow C Stream Interface descriptor.
#[repr(C)]
pub struct ArrowArrayStream {
    pub get_schema: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowSchema) -> c_int>,
    pub get_next: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowArray) -> c_int>,
    pub get_last_error: Option<unsafe extern "C" fn(*mut ArrowArrayStream) -> *const c_char>,
    release: Option<unsafe extern "C" fn(*mut ArrowArrayStream)>,
    private_data: *mut c_void,
}

impl ArrowArrayStream {
    /// # Safety
    /// The fixture transfers exclusive ownership of `private_data` to a matching
    /// callback that accepts this descriptor and marks it released.
    #[cfg(feature = "test-utils")]
    pub unsafe fn from_raw_for_test(
        release: unsafe extern "C" fn(*mut Self),
        private_data: *mut c_void,
    ) -> Self {
        Self {
            release: Some(release),
            private_data,
            ..Self::empty()
        }
    }

    pub const fn empty() -> Self {
        Self {
            get_schema: None,
            get_next: None,
            get_last_error: None,
            release: None,
            private_data: ptr::null_mut(),
        }
    }

    pub fn is_released(&self) -> bool {
        self.release.is_none()
    }
}

impl Default for ArrowArrayStream {
    fn default() -> Self {
        Self::empty()
    }
}

impl Drop for ArrowArrayStream {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: `self` is a valid initialized `ArrowArrayStream` whose `release` callback
            // releases its private state and clears `self.release` per the Arrow C Stream spec.
            unsafe { release(ptr::from_mut(self)) };
            self.release = None;
        }
    }
}

/// Stops Rust panics at C ABI boundaries and passes the panic text to the caller's error path.
pub fn catch_ffi_panic<T>(body: impl FnOnce() -> T, on_panic: impl FnOnce(&str) -> T) -> T {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(payload) => {
            if let Some(message) = payload.downcast_ref::<String>() {
                on_panic(message)
            } else if let Some(message) = payload.downcast_ref::<&str>() {
                on_panic(message)
            } else {
                // A custom panic payload can itself panic while being dropped.
                std::mem::forget(payload);
                on_panic("Rust panic without a message")
            }
        }
    }
}
