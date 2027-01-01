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

//! Pure logical relational algebra (`LogicalPlan`), untyped/typed expressions (`UntypedExpr`,
//! `Expr`), `SinkSpec`, and `StatisticsProvider`. Re-exports foundation types from
//! `goose-common`, `goose-types`, `goose-variant`, and `goose-value` during crate migration.

pub mod decimal {
    pub use goose_types::decimal::*;
    pub use goose_value::decimal::*;

    pub use crate::expr::decimal::*;
}
pub mod display;
pub mod domain;
pub use goose_common::error;
pub mod expr;
pub use goose_common::BUILD_VERSION;
pub use goose_common::ByteSizeParseError;
pub use goose_common::DurationParseError;
pub use goose_common::DurationSpec;
pub use goose_common::ENGINE_VERSION;
pub use goose_common::ExecutionLimits;
pub use goose_common::ExplainFormat;
pub use goose_common::ExplainOptions;
pub use goose_common::GIT_SHA;
pub use goose_common::GlobalContext;
pub use goose_common::GlobalContextBuilder;
pub use goose_common::GlobalContextGuard;
pub use goose_common::IdentRef;
pub use goose_common::SpillTargets;
pub use goose_common::StageExecutionMode;
pub use goose_common::TenantTag;
pub use goose_common::TenantTagError;
pub use goose_common::TenantWfqSnapshot;
pub use goose_common::WfqClock;
pub use goose_common::WithGlobalContext;
pub use goose_common::clamp_limit;
pub use goose_common::hash;
pub use goose_common::parse_byte_size;
pub use goose_common::register_allocator_purge_hook;
pub use goose_common::runtime;
pub use goose_common::sample_bits;
pub use goose_common::task_path;
pub use goose_common::tenant;
pub use goose_common::timeline;
pub use goose_common::wfq;
pub mod memo;
mod partition;
pub use partition::PartitionConfig;
pub use partition::PartitionTransform;
pub use partition::PartitionTransformExt;
mod table_change;
pub use table_change::ColumnChange;
pub use table_change::ColumnName;
pub use table_change::ColumnType;
pub use table_change::TableChange;
pub mod plan;
pub mod properties;
pub mod recursion;
pub mod relation_ref;
pub mod rkyv_ext;
pub use relation_ref::RelationRef;
mod span;
pub use span::SourceSpan;
pub use span::TypeDiagnostic;
pub mod stats;
#[cfg(feature = "test-utils")]
pub mod test_support;
pub mod tree;
pub mod types {
    pub use goose_types::temporal::*;
    pub use goose_types::types::*;
    pub use goose_value::BitwiseScalar;
    pub use goose_value::ScalarValue;
    pub use goose_value::VariantBuilderExt;
    pub use goose_value::cast_variant_ref;
    pub use goose_value::decode_hex;
    pub use goose_value::decode_hex_into;
    pub use goose_value::float_to_bool;
    pub use goose_value::is_cast_supported;
    pub use goose_value::parse_cast_bool;
    pub use goose_value::parse_int_text;
    pub use goose_value::rounded_integer;
}
pub mod untyped_expr;
pub use goose_variant as variant;
pub mod verify;

mod window;
pub use error::ErrorCategory;
pub use error::ErrorCode;
pub use error::ErrorContext;
pub use error::ErrorFrame;
pub use error::ErrorReport;
pub use error::IrError;
pub use expr::AggFunc;
pub use expr::BinaryOp;
pub use expr::Expr;
pub use expr::ExprEffects;
pub use expr::ExprProperties;
pub use expr::Fallibility;
pub use expr::LiteralIdentity;
pub use expr::ScalarFunc;
pub use expr::ScalarNullBehavior;
pub use expr::UnaryOp;
pub use expr::Volatility;
pub use expr::avg;
pub use expr::binary;
pub use expr::cast;
pub use expr::col;
pub use expr::col_ref;
pub use expr::col_typed;
pub use expr::col_with_id;
pub use expr::combine_conjunction;
pub use expr::count;
pub use expr::count_distinct;
pub use expr::count_star;
pub use expr::is_not_null;
pub use expr::is_null;
pub use expr::lit;
pub use expr::max;
pub use expr::min;
#[cfg(feature = "test-utils")]
pub use expr::qualified_col;
pub use expr::scalar_fn;
pub use expr::split_conjunction;
pub use expr::split_conjunction_ref;
pub use expr::sum;
pub use expr::try_cast;
pub use expr::unary;
pub use memo::PlanId;
pub use plan::AsofJoinSpec;
pub use plan::AsofJoinType;
pub use plan::AsofMatchOp;
pub use plan::CasGenericCatalogBase;
pub use plan::CasGenericCatalogWrite;
pub use plan::ColumnProjection;
pub use plan::ColumnWriteOptions;
pub use plan::CommitGovernance;
pub use plan::CommitPrecondition;
pub use plan::CsvSinkOptions;
pub use plan::CteDef;
pub use plan::GroupingSet;
pub use plan::IcebergBaseSpec;
pub use plan::IcebergDataFormat;
pub use plan::JoinKind;
pub use plan::JoinType;
pub use plan::LogicalPlan;
pub use plan::MarkInSpec;
pub use plan::PERMISSION_CTE_ID_BIT;
pub use plan::ParquetEncoderProfile;
pub use plan::Partitioning;
pub use plan::ScanField;
pub use plan::ScanKeySet;
pub use plan::SinkFormat;
pub use plan::SinkOptions;
pub use plan::SinkSortField;
pub use plan::SinkSpec;
pub use plan::SinkWriteMode;
pub use plan::SortExpr;
pub use plan::TableScanSpec;
pub use plan::UnnestMode;
pub use plan::WriteOriginWire;
pub use plan::advance_cte_id_past;
pub use plan::is_permission_cte_id;
pub use plan::join_condition;
pub use plan::next_cte_id;
pub use plan::ordinary_cte_id;
pub use plan::split_join_condition;
pub use plan::split_join_condition_with;
pub use plan::strip_permission_cte_bit;
pub use plan::tag_permission_cte_id;
pub use stats::ColumnLengthStats;
pub use stats::ColumnStatistics;
pub use stats::PartitionLengthSummary;
pub use stats::StatisticsProvider;
pub use stats::TableStatistics;
pub use tree::Transformed;
pub use tree::map_expr_children;
pub use tree::map_expr_children_infallible;
pub use tree::map_plan_children;
pub use tree::transform_expr_down_infallible;
pub use tree::transform_expr_up;
pub use tree::transform_expr_up_infallible;
pub use tree::transform_expr_up_opt;
pub use tree::transform_plan_down_infallible;
pub use tree::transform_plan_exprs;
pub use tree::transform_plan_exprs_infallible;
pub use tree::transform_plan_exprs_opt;
pub use tree::transform_plan_up;
pub use tree::transform_plan_up_infallible;
pub use tree::try_map_expr_children;
pub use tree::try_map_plan_children;
pub use tree::try_transform_expr_up;
pub use types::BoundColumnId;
pub use types::ColumnId;
pub use types::DataType;
pub use types::Field;
pub use types::ScalarValue;
pub use types::Schema;
pub use types::VariantBuilderExt;
pub use types::cast_variant_ref;
pub use types::civil_from_days;
pub use types::days_from_civil;
pub use types::format_date32;
pub use types::format_timestamp_micros;
pub use types::is_cast_supported;
pub use types::next_bound_column_id;
pub use types::next_column_id;
pub use types::parse_date32;
pub use types::write_timestamp_micros;
pub use untyped_expr::UntypedExpr;
pub use untyped_expr::UntypedSortExpr;
pub use untyped_expr::UntypedWindowExpr;
pub use variant::ArrayRef;
pub use variant::ObjectRef;
pub use variant::PathSegment;
pub use variant::VariantBuilder;
pub use variant::VariantPath;
pub use variant::VariantRef;
pub use variant::VariantValue;
pub use window::FrameBound;
pub use window::RangeOffset;
pub use window::WindowExpr;
pub use window::WindowFrame;
pub use window::WindowFunc;
