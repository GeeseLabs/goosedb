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

//! Resume a block with physical inputs left over from the previous tile.
//! Validity is deliberately stale even on dead lanes.

use goose_exec::test_utils::primitives::lane_ir::KernelErrorKind;
use goose_exec::test_utils::primitives::lane_ir::LaneInst;
use goose_exec::test_utils::primitives::lane_ir::LaneLowerer;
use goose_exec::test_utils::primitives::lane_ir::LaneType;
use goose_exec::test_utils::primitives::lane_ir::Reg;
use goose_exec::test_utils::primitives::lane_ir::TileFrame;
use goose_exec::test_utils::primitives::lane_ir::eval_tile;
use goose_ir::Schema;

#[test]
fn arithmetic_ignores_stale_valid_inputs_after_a_mask() {
    let mut block = LaneLowerer::new(&Schema::empty()).finish();
    let lhs = Reg(0);
    let rhs = Reg(1);
    let guard = Reg(2);
    let dst = Reg(3);
    let ty = LaneType::I64;
    for (op, wide, expected) in [
        (
            LaneInst::Div64 {
                dst,
                lhs,
                rhs,
                ty,
                check_div_zero: true,
            },
            false,
            3,
        ),
        (LaneInst::Rem64 { dst, lhs, rhs, ty }, false, 1),
        (
            LaneInst::Neg64 {
                dst,
                src: lhs,
                ty,
                checked: true,
            },
            false,
            -7,
        ),
        (LaneInst::Neg128 { dst, src: lhs }, true, -7),
        (
            LaneInst::Scale128 {
                dst,
                src: lhs,
                from_precision: None,
                from_scale: 0,
                to_scale: 2,
                max_precision: 38,
            },
            true,
            700,
        ),
    ] {
        let value_type = if wide { LaneType::Wide128 } else { ty };
        block.reg_types = vec![value_type, ty, LaneType::Bool, value_type];
        block.insts = vec![
            LaneInst::EmitMask {
                src: guard,
                compare: None,
                metric_slot: None,
            },
            op,
        ];
        let mut frame = TileFrame::for_program(&block);
        for live in [
            1,
            1_u64 << 63,
            0x5555_5555_5555_5555,
            0xaaaa_aaaa_aaaa_aaaa,
            0,
        ] {
            frame.valid.fill(u64::MAX);
            frame.dec64_bound.fill(u64::MAX);
            frame.lo[2][0] = live;
            for i in 0..64 {
                let (a, b) = if (live >> i) & 1 != 0 {
                    (7_i128, 2)
                } else if wide {
                    (i128::MIN, -1)
                } else if (i / 2) % 2 == 0 {
                    (i128::from(i64::MIN), -1)
                } else {
                    (1, 0)
                };
                frame.lo[0][i] = a as u64;
                frame.lo[1][i] = b as u64;
                if wide {
                    frame.hi[0][i] = (a >> 64) as i64;
                }
            }
            // SAFETY: The program has no column loads or stores. Registers 0..3
            // hold the two operands and the predicate. Only register 3 is written.
            let result = unsafe { eval_tile(&block, &[], &mut [], None, 0, 64, &mut frame) };
            assert_eq!(result.active_mask, live);
            assert_eq!(result.error_mask, 0, "{:?}", block.insts);
            assert_eq!(result.error_kind, KernelErrorKind::None);
            assert_eq!(frame.valid[3] & live, live);
            for i in 0..64 {
                if (live >> i) & 1 != 0 {
                    assert_eq!(frame.lo[3][i] as i64, expected);
                    if wide {
                        assert_eq!(frame.wide_lane(3, i).hi, expected >> 63);
                    }
                }
            }
        }
    }
}
