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

//! Shared static-dispatch macros for fixed-width [`crate::FlatVector`] variants.
//!
//! These macros eliminate repeated 8–12 arm `match` boilerplate across operators and
//! expression evaluators while monomorphizing directly onto each variant's typed slice.

/// Dispatch a `&FlatVector` across all 8 integer variants (`Int8`..`UInt64`).
#[macro_export]
macro_rules! for_each_int_flat {
    ($vec:expr, |$values:pat_param, $nulls:pat_param| $body:expr, $other:expr $(,)?) => {
        match $vec {
            $crate::FlatVector::Int8 {
                values: $values,
                nulls: $nulls,
            } => $body,
            $crate::FlatVector::Int16 {
                values: $values,
                nulls: $nulls,
            } => $body,
            $crate::FlatVector::Int32 {
                values: $values,
                nulls: $nulls,
            } => $body,
            $crate::FlatVector::Int64 {
                values: $values,
                nulls: $nulls,
            } => $body,
            $crate::FlatVector::UInt8 {
                values: $values,
                nulls: $nulls,
            } => $body,
            $crate::FlatVector::UInt16 {
                values: $values,
                nulls: $nulls,
            } => $body,
            $crate::FlatVector::UInt32 {
                values: $values,
                nulls: $nulls,
            } => $body,
            $crate::FlatVector::UInt64 {
                values: $values,
                nulls: $nulls,
            } => $body,
            _ => $other,
        }
    };
}

/// Dispatch a `&FlatVector` across all 10 `Ord` integer and temporal variants
/// (`Int8`..`UInt64`, `Date32`, `TimestampMicros`).
#[macro_export]
macro_rules! for_each_ord_int_flat {
    ($vec:expr, |$values:pat_param, $nulls:pat_param| $body:expr, $other:expr $(,)?) => {
        $crate::for_each_int_flat!(
            $vec,
            |$values, $nulls| $body,
            match $vec {
                $crate::FlatVector::Date32 {
                    values: $values,
                    nulls: $nulls,
                } => $body,
                $crate::FlatVector::TimestampMicros {
                    values: $values,
                    nulls: $nulls,
                } => $body,
                _ => $other,
            }
        )
    };
}

/// Dispatch a pair of same-variant `&FlatVector`s across all 10 `Ord` integer and temporal
/// variants (`Int8`..`UInt64`, `Date32`, `TimestampMicros`).
#[macro_export]
macro_rules! for_each_ord_int_flat_pair {
    (($lhs:expr, $rhs:expr), |$a:pat_param, $b:pat_param| $body:expr, $other:expr $(,)?) => {
        match ($lhs, $rhs) {
            (
                $crate::FlatVector::Int8 { values: $a, .. },
                $crate::FlatVector::Int8 { values: $b, .. },
            ) => $body,
            (
                $crate::FlatVector::Int16 { values: $a, .. },
                $crate::FlatVector::Int16 { values: $b, .. },
            ) => $body,
            (
                $crate::FlatVector::UInt8 { values: $a, .. },
                $crate::FlatVector::UInt8 { values: $b, .. },
            ) => $body,
            (
                $crate::FlatVector::UInt16 { values: $a, .. },
                $crate::FlatVector::UInt16 { values: $b, .. },
            ) => $body,
            (
                $crate::FlatVector::UInt32 { values: $a, .. },
                $crate::FlatVector::UInt32 { values: $b, .. },
            ) => $body,
            (
                $crate::FlatVector::UInt64 { values: $a, .. },
                $crate::FlatVector::UInt64 { values: $b, .. },
            ) => $body,
            (
                $crate::FlatVector::Int32 { values: $a, .. },
                $crate::FlatVector::Int32 { values: $b, .. },
            )
            | (
                $crate::FlatVector::Date32 { values: $a, .. },
                $crate::FlatVector::Date32 { values: $b, .. },
            ) => $body,
            (
                $crate::FlatVector::Int64 { values: $a, .. },
                $crate::FlatVector::Int64 { values: $b, .. },
            )
            | (
                $crate::FlatVector::TimestampMicros { values: $a, .. },
                $crate::FlatVector::TimestampMicros { values: $b, .. },
            ) => $body,
            _ => $other,
        }
    };
}
