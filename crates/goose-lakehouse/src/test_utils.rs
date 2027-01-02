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

//! Internal hooks re-exported exclusively under the `test-utils` feature for
//! lakehouse unit tests. Default production builds never compile this module.

pub mod iceberg;
pub mod sigv4;

pub mod delegation {
    pub use crate::delegation::secure_url;

    pub trait MountSpecTestExt {
        fn set_delegated_auth(&mut self, mode: Option<crate::mounts::AuthMode>);
        fn delegated_token<'a>(
            &'a self,
            identity: &'a crate::auth::CallerIdentity,
        ) -> impl std::future::Future<Output = exn::Result<String, crate::IoError>> + Send + 'a;
    }

    impl MountSpecTestExt for crate::mounts::MountSpec {
        fn set_delegated_auth(&mut self, mode: Option<crate::mounts::AuthMode>) {
            self.delegated_auth = mode;
        }
        fn delegated_token<'a>(
            &'a self,
            identity: &'a crate::auth::CallerIdentity,
        ) -> impl std::future::Future<Output = exn::Result<String, crate::IoError>> + Send + 'a
        {
            crate::mounts::MountSpec::delegated_token(self, identity)
        }
    }
}

pub mod secrets {
    pub trait SecretSpecTestExt {
        fn name_ref(&self) -> &str;
        fn option(&self, key: &str) -> Option<&str>;
        fn optional_aws_identity(
            &self,
        ) -> exn::Result<Option<crate::aws_credentials::AwsCredentials>, crate::IoError>;
        fn aws_workload_chain(&self) -> Option<&crate::aws_credentials::chain::Chain>;
    }

    impl SecretSpecTestExt for crate::secrets::SecretSpec {
        fn name_ref(&self) -> &str {
            &self.name
        }
        fn option(&self, key: &str) -> Option<&str> {
            self.option(key)
        }
        fn optional_aws_identity(
            &self,
        ) -> exn::Result<Option<crate::aws_credentials::AwsCredentials>, crate::IoError> {
            self.optional_aws_identity()
        }
        fn aws_workload_chain(&self) -> Option<&crate::aws_credentials::chain::Chain> {
            self.aws_workload_chain()
        }
    }
}

pub mod location {
    pub use crate::location::parquet_member;
}

pub mod sink {
    pub const GOOSE_STRIPE_ENCODE_COPIES: usize = crate::sink::GOOSE_STRIPE_ENCODE_COPIES;
    pub use crate::sink::memory::GooseMemory;
    pub use crate::sink::memory::IcebergLayoutKey;
    pub use crate::sink::memory::RetainedOutput;

    pub mod lock {
        pub use crate::sink::lock::lock_sink_target;
    }

    pub fn shared_iceberg_write_layout(
        key: Option<IcebergLayoutKey>,
        resolve: impl FnOnce() -> exn::Result<
            (
                std::sync::Arc<crate::iceberg::metadata::IcebergSchema>,
                crate::iceberg::metadata::IcebergDataFormat,
            ),
            crate::IoError,
        >,
    ) -> exn::Result<
        (
            std::sync::Arc<crate::iceberg::metadata::IcebergSchema>,
            crate::iceberg::metadata::IcebergDataFormat,
        ),
        crate::IoError,
    > {
        crate::sink::shared_iceberg_write_layout(key, resolve)
    }

    pub trait SinkConfigTestExt {
        fn goose_write_options(&self) -> crate::goose_db::GooseWriteOptions;
    }

    impl SinkConfigTestExt for crate::sink::SinkConfig {
        fn goose_write_options(&self) -> crate::goose_db::GooseWriteOptions {
            self.goose_write_options()
        }
    }

    pub trait DriverSinkWriterTestExt {
        fn set_memory_reservations(&mut self, reservations: goose_vector::SinkMemoryReservations);
    }

    impl DriverSinkWriterTestExt for crate::sink::DriverSinkWriter {
        fn set_memory_reservations(&mut self, reservations: goose_vector::SinkMemoryReservations) {
            self.set_memory_reservations(reservations);
        }
    }
}

pub mod stage_scan {
    pub use goose_io::stage_scan::CUSTOM_STAGE_SCAN;
    pub use goose_io::stage_scan::IoStageScanPayload;
    pub use goose_io::stage_scan::ParquetStageFile;
    pub use goose_io::stage_scan::ParquetStageScan;
    pub use goose_io::stage_scan::STAGE_HEADER_LEN;
    pub use goose_io::stage_scan::TextStageFile;
    pub use goose_io::stage_scan::TextStageScan;
    pub use goose_io::stage_scan::WireField;
    pub use goose_io::stage_scan::WireScalar;
    pub use goose_io::stage_scan::WireSchema;
    pub use goose_io::stage_scan::WireTextFormat;
    pub use goose_io::stage_scan::custom;
    pub use goose_io::stage_scan::decode_io_stage_scan;
    pub use goose_io::stage_scan::encode_custom_stage_source;
    pub use goose_io::stage_scan::encode_custom_stage_source_with_options;
    pub use goose_io::stage_scan::encode_io_stage_scan;

    pub use crate::stage_scan::IcebergStageDataEntry;
    pub use crate::stage_scan::IcebergStageScan;
    pub use crate::stage_scan::WireDataFileEntry;
    pub use crate::stage_scan::WireTrackedFile;
    pub use crate::stage_scan::decode_iceberg_stage_scan;
    pub use crate::stage_scan::decode_stage_source;
}

pub mod iceberg_evolution {
    pub use crate::iceberg::reader::variant_evolution::Child;
    pub use crate::iceberg::reader::variant_evolution::Layout;
}

pub mod parquet_variant {
    pub use crate::parquet_variant::ArrowScanCache;
}

pub mod goose_db {
    pub use goose_io::test_utils::goose_db::GooseFileTestExt;
    pub use goose_io::test_utils::goose_db::GooseFragment;
    pub use goose_io::test_utils::goose_db::GooseTableSourceTestExt;
    pub use goose_io::test_utils::goose_db::codec;

    pub mod scan {
        pub use goose_io::test_utils::goose_db::scan::GooseMorsel;
        pub use goose_io::test_utils::goose_db::scan::SharedColMeta;
        pub use goose_io::test_utils::goose_db::scan::SharedStripeMeta;
        pub use goose_io::test_utils::goose_db::scan::check_coalesce_whole_col;
        pub use goose_io::test_utils::goose_db::scan::coalesce;
        pub use goose_io::test_utils::goose_db::scan::cursor;
        pub use goose_io::test_utils::goose_db::scan::packed_exec;
        pub use goose_io::test_utils::goose_db::scan::slice_coalesced_paged_col;
        pub use goose_io::test_utils::goose_db::scan::table_source;

        pub fn with_goose_delete_positions(
            morsel: &goose_vector::IoMorsel,
            delete_positions: std::sync::Arc<roaring::RoaringTreemap>,
        ) -> Option<goose_vector::IoMorsel> {
            goose_io::goose_db::scan::with_goose_delete_positions(
                morsel,
                crate::delete_mask::RoaringDeleteMask::from_arc(delete_positions),
            )
        }
    }
}
