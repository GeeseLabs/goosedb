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

//! Object-store abstractions, OpenDAL transport, HTTP clients, local positional/`io_uring` I/O,
//! location hygiene, and byte-weighted fair-queue device scheduling.

pub(crate) mod error_detail;
pub mod http_client;
pub(crate) mod io_channel;
pub(crate) mod io_scheduler;
pub(crate) mod local_io;
pub(crate) mod location;
pub mod object_store;
pub mod opendal_store;
pub mod percent;
pub(crate) mod pread;
pub(crate) mod uring;
#[cfg(any(windows, feature = "test-utils"))]
pub(crate) mod windows_file;
