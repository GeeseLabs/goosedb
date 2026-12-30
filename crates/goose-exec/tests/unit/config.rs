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

use goose_exec::test_utils::config::*;
use goose_exec::test_utils::ext::ExecutionConfigTestExt;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

#[test]
fn effective_morsel_size_adapts_to_projected_width_and_caps_at_configured_size() {
    let cfg = ExecutionConfig::default();
    let narrow = Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int64, false),
    ]);
    assert_eq!(
        cfg.effective_morsel_size(&narrow, None, false),
        cfg.morsel_size
    );

    // 50 wide Utf8 columns (~1,200 B/row) scale down below 65,536 when unfiltered.
    let wide = Schema::new(
        (0..50)
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
            .collect(),
    );
    let wide_morsel = cfg.effective_morsel_size(&wide, None, false);
    assert!(wide_morsel < cfg.morsel_size && wide_morsel >= 4_096);
    // Late-materialized filtered scans keep full morsel size to preserve whole-RG Parquet
    // scans.
    assert_eq!(
        cfg.effective_morsel_size(&wide, None, true),
        cfg.morsel_size
    );
    // Projecting just 2 columns keeps full morsel size.
    assert_eq!(
        cfg.effective_morsel_size(&wide, Some(&[0, 1]), false),
        cfg.morsel_size
    );
    // Tight memory limit further scales down unfiltered wide morsels.
    let tight = cfg
        .clone()
        .with_num_drivers(8)
        .with_memory_limit_bytes(Some(128 * 1024 * 1024));
    assert!(tight.effective_morsel_size(&wide, None, false) <= wide_morsel);
    // Explicitly small configured morsel_size is never increased.
    let small = cfg.clone().with_morsel_size(1_024);
    assert_eq!(small.effective_morsel_size(&wide, None, false), 1_024);
}

#[test]
fn execution_config_defaults_scale_with_host_memory_capacity() {
    const MIB: usize = 1 << 20;
    const GIB: usize = 1 << 30;

    let unknown = goose_ir::GlobalContext::isolated().parallelism(1).build();
    {
        let _guard = unknown.enter();
        let cfg = ExecutionConfig::default();
        assert_eq!(
            cfg.worker_inbox_limit_bytes,
            DEFAULT_WORKER_INBOX_LIMIT_BYTES
        );
        assert_eq!(cfg.exchange_credit_window_bytes, 32 * MIB);
        assert_eq!(cfg.target_morsel_bytes(), 32 * MIB);
    }

    let small_host = goose_ir::GlobalContext::isolated()
        .parallelism(4)
        .env("GOOSE_AQE_DISABLE", "1")
        .env("GOOSE_AQE_SWAP_BUILD", "0")
        .env("GOOSE_SPECULATION_DISABLE", "1")
        .cgroup_memory_limit_bytes(Some(512 * MIB))
        .build();
    {
        let _guard = unknown.enter();
        let cfg = goose_exec::config::EngineConfig::for_host(&small_host);
        assert_eq!(cfg.num_drivers, 4);
        assert!(!cfg.aqe_enabled);
        assert!(!cfg.speculation.enabled);
        assert_eq!(cfg.aqe_swap_build_ratio, 0);
        assert_eq!(
            cfg.worker_inbox_limit_bytes,
            512 * MIB / 100 * 15 + (512 * MIB % 100) * 15 / 100
        );
        assert!(cfg.exchange_credit_window_bytes < 4 * MIB);
        assert_eq!(cfg.target_morsel_bytes(), 8 * MIB);
    }

    let large_host = goose_ir::GlobalContext::isolated()
        .parallelism(32)
        .cgroup_memory_limit_bytes(Some(256 * GIB))
        .build();
    {
        let _guard = large_host.enter();
        let cfg = ExecutionConfig::default();
        assert_eq!(cfg.worker_inbox_limit_bytes, 16 * GIB);
        assert_eq!(cfg.exchange_credit_window_bytes, 128 * MIB);
        assert_eq!(cfg.target_morsel_bytes(), 32 * MIB);
    }
}
