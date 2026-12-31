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

use goose_types::BoundColumnId;
use goose_types::ColumnId;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_types::next_bound_column_id;

#[test]
fn unique_id_lookup_tracks_repeated_columns_across_index_rebuilds() {
    for width in [2, 15, 16, 64] {
        let mut schema = Schema::from_fields(
            (1..=width)
                .map(|i| Field::new("same_name", DataType::Int64, false).with_id(ColumnId(i))),
        );
        let check = |schema: &Schema| {
            for id in (0..=width + 1).map(ColumnId) {
                let slots: Vec<_> = (0..schema.len())
                    .filter(|&i| id.is_bound() && schema.field(i).column_id() == id)
                    .collect();
                assert_eq!(schema.index_of_id(id), slots.first().copied());
                assert_eq!(schema.required_indices(&[id].into()), slots);
                let expected = match slots.as_slice() {
                    [i] => Some(*i),
                    _ => None,
                };
                assert_eq!(schema.unique_index_of_id(id), expected);
            }
        };
        check(&schema);
        for id in [ColumnId(1), ColumnId::UNBOUND, ColumnId(width)] {
            schema.fields.last_mut().unwrap().id = id;
            check(&schema);
            schema.fields.rebuild_index();
            check(&schema);
        }
    }
}

#[test]
fn qualified_column_lookup_never_binds_to_unrelated_table() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_qualifier("a"),
        Field::new("x", DataType::Int64, false).with_qualifier("a"),
        Field::new("y", DataType::Int64, false).with_qualifier("b"),
    ]);
    assert_eq!(schema.index_of_column(Some("a"), "id"), Some(0));
    assert_eq!(schema.index_of_column(Some("b"), "id"), None);
    assert_eq!(schema.index_of_column(None, "id"), Some(0));

    let bare = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    assert_eq!(bare.index_of_column(Some("b"), "id"), None);
    assert_eq!(bare.index_of_column(None, "id"), Some(0));
}

#[test]
fn qualified_lookup_never_matches_a_dotted_column_name() {
    // Wide schemas answer from an index and narrow ones from a scan.
    for padding in [0, 64] {
        let mut fields = vec![Field::new("a.b", DataType::Int64, false)];
        fields.extend((0..padding).map(|i| Field::new(format!("p{i}"), DataType::Int64, false)));
        let dotted = Schema::new(fields.clone());
        assert_eq!(dotted.index_of_column(Some("a"), "b"), None);
        assert_eq!(dotted.index_of_column(None, "a.b"), Some(0));

        fields.push(Field::new("b", DataType::Int64, false).with_qualifier("a"));
        fields.push(Field::new("c.d", DataType::Int64, false).with_qualifier("a.b"));
        let both = Schema::new(fields);
        assert_eq!(both.index_of_column(Some("a"), "b"), Some(padding + 1));
        assert_eq!(both.index_of_column(Some("a.b"), "c.d"), Some(padding + 2));
        assert_eq!(both.index_of_column(Some("a"), "b.c.d"), None);
        assert_eq!(both.index_of_column(Some("a.b.c"), "d"), None);
    }
}

#[test]
fn bound_column_id_typestate_niche_and_schema_lookup() {
    assert_eq!(std::mem::size_of::<BoundColumnId>(), 4);
    assert_eq!(std::mem::size_of::<Option<BoundColumnId>>(), 4);
    assert_eq!(BoundColumnId::new(0), None);
    assert_eq!(ColumnId::UNBOUND.to_bound(), None);

    let b1 = next_bound_column_id();
    let b2 = next_bound_column_id();
    assert_ne!(b1, b2);
    let c1: ColumnId = b1.into();
    assert_eq!(c1.to_bound(), Some(b1));
    assert_eq!(b1, c1);
    assert_eq!(c1, b1);
    assert_eq!(format!("{b1}"), format!("{c1}"));

    for padding in [0, 20] {
        let mut fields = vec![
            Field::new("k", DataType::Int64, false).with_id(b1.into()),
            Field::new("k", DataType::Int64, false).with_id(b2.into()),
        ];
        fields.extend((0..padding).map(|i| Field::new(format!("p{i}"), DataType::Int64, false)));
        let schema = Schema::new(fields);
        assert_eq!(schema.index_of_bound_id(b1), Some(0));
        assert_eq!(schema.unique_index_of_bound_id(b1), Some(0));
        assert_eq!(schema.index_of_bound_id(b2), Some(1));
        assert_eq!(schema.unique_index_of_bound_id(b2), Some(1));
        assert_eq!(
            schema.column_id_index().get_bound(b1).map(|m| m.first),
            Some(0)
        );
        assert_eq!(
            schema.column_id_index().get_bound(b2).map(|m| m.first),
            Some(1)
        );
    }
}
