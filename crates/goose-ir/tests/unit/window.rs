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

mod tests {
    use goose_ir::*;

    #[test]
    fn only_backward_values_preserve_a_rank_prefix() {
        use WindowFrameBound::*;
        use WindowFunc::*;
        let rank = WindowExpr {
            func: RowNumber,
            args: vec![],
            order_by: vec![],
            partition_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let prefix = |func, args, frame| {
            WindowExpr::prefix_function([
                &rank,
                &WindowExpr {
                    func,
                    args,
                    frame,
                    ..rank.clone()
                },
            ])
        };
        for args in [
            vec![col("v")],
            vec![col("v"), lit(0_i64)],
            vec![col("v"), lit(ScalarValue::UInt64(u64::MAX))],
        ] {
            assert_eq!(prefix(Lag, args, None), Some(RowNumber));
        }
        for offset in [col("n"), lit(-1_i64), lit(1.5_f64)] {
            assert_eq!(prefix(Lag, vec![col("v"), offset], None), None);
        }
        for func in [Lead, LastValue] {
            assert_eq!(prefix(func, vec![col("v")], None), None);
        }
        let frame = |end| {
            Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: Preceding(2),
                end,
            })
        };
        assert_eq!(
            prefix(FirstValue, vec![col("v")], frame(CurrentRow)),
            Some(RowNumber)
        );
        assert_eq!(
            prefix(FirstValue, vec![col("v")], frame(Following(1))),
            None
        );
        assert_eq!(prefix(FirstValue, vec![col("v")], None), Some(RowNumber));
        // FIRST_VALUE IGNORE NULLS under a RANGE frame must retain peer rows so a
        // leading NULL peer can still see a later non-NULL peer with the same order key.
        let fv_ignore_range = WindowExpr {
            func: FirstValue,
            args: vec![col("v")],
            ignore_nulls: true,
            ..rank.clone()
        };
        assert_eq!(
            WindowExpr::prefix_function([&rank, &fv_ignore_range]),
            Some(Rank)
        );
        let fv_ignore_rows = WindowExpr {
            frame: frame(CurrentRow),
            ..fv_ignore_range.clone()
        };
        assert_eq!(
            WindowExpr::prefix_function([&rank, &fv_ignore_rows]),
            Some(RowNumber)
        );
    }
}
