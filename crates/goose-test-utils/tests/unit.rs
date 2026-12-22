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

#[path = "unit/comparison.rs"]
mod comparison;
#[path = "unit/fault.rs"]
mod fault;
#[path = "unit"]
mod fuzz {
    mod mutate;
}
#[path = "unit"]
mod oracle {
    #[path = "."]
    mod scalar_ref {
        #[path = "scalar_ref.rs"]
        mod tests;
    }
}
#[path = "unit/slt.rs"]
mod slt;
#[path = "unit/dst.rs"]
mod tests;
