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

use std::fmt;
use std::sync::Arc;

pub const DEFAULT_TENANT_ID: &str = "default";
pub const DEFAULT_TENANT_WEIGHT: u32 = 100;
pub const MIN_TENANT_WEIGHT: u32 = 1;
pub const MAX_TENANT_WEIGHT: u32 = 10_000;
pub const MAX_TENANT_ID_LEN: usize = 128;

/// Trusted scheduling identity. The default identity needs no heap storage.
#[derive(Clone, Debug, Eq, PartialEq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct TenantTag {
    id: Option<Arc<str>>,
    weight: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantTagError {
    InvalidId,
    InvalidWeight,
}
impl fmt::Display for TenantTagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidId => "Invalid tenant ID (expected 1 to 128 ASCII identifier bytes)",
            Self::InvalidWeight => "Tenant weight must be between 1 and 10000",
        })
    }
}
impl std::error::Error for TenantTagError {}

impl Default for TenantTag {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TenantTag {
    const DEFAULT: Self = Self {
        id: None,
        weight: DEFAULT_TENANT_WEIGHT,
    };
    pub fn new(id: impl AsRef<str>, weight: u32) -> Result<Self, TenantTagError> {
        let id = id.as_ref();
        if !(1..=MAX_TENANT_ID_LEN).contains(&id.len())
            || !id.bytes().all(|b| {
                b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':' | b'@' | b'/')
            })
        {
            return Err(TenantTagError::InvalidId);
        }
        if !(MIN_TENANT_WEIGHT..=MAX_TENANT_WEIGHT).contains(&weight) {
            return Err(TenantTagError::InvalidWeight);
        }
        Ok(Self {
            id: (id != DEFAULT_TENANT_ID).then(|| Arc::from(id)),
            weight,
        })
    }
    pub fn id(&self) -> &str {
        self.id.as_deref().unwrap_or(DEFAULT_TENANT_ID)
    }
    pub fn weight(&self) -> u32 {
        self.weight
    }
    pub fn is_default(&self) -> bool {
        self.id.is_none() && self.weight == DEFAULT_TENANT_WEIGHT
    }
}
