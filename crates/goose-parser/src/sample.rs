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

use super::ddl::OptionValue;
use crate::SourceSpan;

#[derive(Debug, Clone, Copy)]
pub enum SampleProcedure {
    LoadSample,
    SampleQuery,
}
impl SampleProcedure {
    pub fn writes_tables(self) -> bool {
        matches!(self, Self::LoadSample)
    }
}

#[derive(Debug)]
pub struct SampleArgument {
    pub name: Option<String>,
    pub value: OptionValue,
    pub span: SourceSpan,
}

#[derive(Debug)]
pub struct SampleCall {
    pub procedure: SampleProcedure,
    pub arguments: Vec<SampleArgument>,
    pub arguments_span: SourceSpan,
}
