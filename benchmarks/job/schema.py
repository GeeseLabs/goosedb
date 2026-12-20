# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Canonical IMDb 21-table schema, query discovery, and offline smoke dataset for JOB (113Q)."""

from __future__ import annotations

import re
from pathlib import Path

JOB_TABLES: dict[str, list[tuple[str, str]]] = {
    "aka_name": [
        ("id", "INTEGER"),
        ("person_id", "INTEGER"),
        ("name", "VARCHAR"),
        ("imdb_index", "VARCHAR"),
        ("name_pcode_cf", "VARCHAR"),
        ("name_pcode_nf", "VARCHAR"),
        ("surname_pcode", "VARCHAR"),
        ("md5sum", "VARCHAR"),
    ],
    "aka_title": [
        ("id", "INTEGER"),
        ("movie_id", "INTEGER"),
        ("title", "VARCHAR"),
        ("imdb_index", "VARCHAR"),
        ("kind_id", "INTEGER"),
        ("production_year", "INTEGER"),
        ("phonetic_code", "VARCHAR"),
        ("episode_of_id", "INTEGER"),
        ("season_nr", "INTEGER"),
        ("episode_nr", "INTEGER"),
        ("note", "VARCHAR"),
        ("md5sum", "VARCHAR"),
    ],
    "cast_info": [
        ("id", "INTEGER"),
        ("person_id", "INTEGER"),
        ("movie_id", "INTEGER"),
        ("person_role_id", "INTEGER"),
        ("note", "VARCHAR"),
        ("nr_order", "INTEGER"),
        ("role_id", "INTEGER"),
    ],
    "char_name": [
        ("id", "INTEGER"),
        ("name", "VARCHAR"),
        ("imdb_index", "VARCHAR"),
        ("imdb_id", "INTEGER"),
        ("name_pcode_nf", "VARCHAR"),
        ("surname_pcode", "VARCHAR"),
        ("md5sum", "VARCHAR"),
    ],
    "comp_cast_type": [
        ("id", "INTEGER"),
        ("kind", "VARCHAR"),
    ],
    "company_name": [
        ("id", "INTEGER"),
        ("name", "VARCHAR"),
        ("country_code", "VARCHAR"),
        ("imdb_id", "INTEGER"),
        ("name_pcode_nf", "VARCHAR"),
        ("name_pcode_sf", "VARCHAR"),
        ("md5sum", "VARCHAR"),
    ],
    "company_type": [
        ("id", "INTEGER"),
        ("kind", "VARCHAR"),
    ],
    "complete_cast": [
        ("id", "INTEGER"),
        ("movie_id", "INTEGER"),
        ("subject_id", "INTEGER"),
        ("status_id", "INTEGER"),
    ],
    "info_type": [
        ("id", "INTEGER"),
        ("info", "VARCHAR"),
    ],
    "keyword": [
        ("id", "INTEGER"),
        ("keyword", "VARCHAR"),
        ("phonetic_code", "VARCHAR"),
    ],
    "kind_type": [
        ("id", "INTEGER"),
        ("kind", "VARCHAR"),
    ],
    "link_type": [
        ("id", "INTEGER"),
        ("link", "VARCHAR"),
    ],
    "movie_companies": [
        ("id", "INTEGER"),
        ("movie_id", "INTEGER"),
        ("company_id", "INTEGER"),
        ("company_type_id", "INTEGER"),
        ("note", "VARCHAR"),
    ],
    "movie_info": [
        ("id", "INTEGER"),
        ("movie_id", "INTEGER"),
        ("info_type_id", "INTEGER"),
        ("info", "VARCHAR"),
        ("note", "VARCHAR"),
    ],
    "movie_info_idx": [
        ("id", "INTEGER"),
        ("movie_id", "INTEGER"),
        ("info_type_id", "INTEGER"),
        ("info", "VARCHAR"),
        ("note", "VARCHAR"),
    ],
    "movie_keyword": [
        ("id", "INTEGER"),
        ("movie_id", "INTEGER"),
        ("keyword_id", "INTEGER"),
    ],
    "movie_link": [
        ("id", "INTEGER"),
        ("movie_id", "INTEGER"),
        ("linked_movie_id", "INTEGER"),
        ("link_type_id", "INTEGER"),
    ],
    "name": [
        ("id", "INTEGER"),
        ("name", "VARCHAR"),
        ("imdb_index", "VARCHAR"),
        ("imdb_id", "INTEGER"),
        ("gender", "VARCHAR"),
        ("name_pcode_cf", "VARCHAR"),
        ("name_pcode_nf", "VARCHAR"),
        ("surname_pcode", "VARCHAR"),
        ("md5sum", "VARCHAR"),
    ],
    "person_info": [
        ("id", "INTEGER"),
        ("person_id", "INTEGER"),
        ("info_type_id", "INTEGER"),
        ("info", "VARCHAR"),
        ("note", "VARCHAR"),
    ],
    "role_type": [
        ("id", "INTEGER"),
        ("role", "VARCHAR"),
    ],
    "title": [
        ("id", "INTEGER"),
        ("title", "VARCHAR"),
        ("imdb_index", "VARCHAR"),
        ("kind_id", "INTEGER"),
        ("production_year", "INTEGER"),
        ("imdb_id", "INTEGER"),
        ("phonetic_code", "VARCHAR"),
        ("episode_of_id", "INTEGER"),
        ("season_nr", "INTEGER"),
        ("episode_nr", "INTEGER"),
        ("series_years", "VARCHAR"),
        ("md5sum", "VARCHAR"),
    ],
}

_QID_RE = re.compile(r"^(\d+)([a-z]+)$")


def query_sort_key(qid: str) -> tuple[int, str]:
    match = _QID_RE.match(qid)
    if match:
        return (int(match.group(1)), match.group(2))
    return (9999, qid)


def discover_queries(queries_dir: Path) -> list[tuple[str, Path]]:
    """Return sorted `[(qid, path), ...]` for all `.sql` files in `queries_dir`."""
    items = [(p.stem, p) for p in queries_dir.glob("*.sql") if _QID_RE.match(p.stem)]
    items.sort(key=lambda pair: query_sort_key(pair[0]))
    return items


def _sql_literal(value: object, col_type: str) -> str:
    if value is None:
        return f"CAST(NULL AS {col_type})"
    if isinstance(value, int):
        return f"CAST({value} AS {col_type})"
    escaped = str(value).replace("'", "''")
    return f"CAST('{escaped}' AS {col_type})"


def smoke_rows_for_table(table: str) -> list[tuple[object, ...]]:
    """Return deterministic synthetic rows covering JOB foreign-key joins and string filters."""
    rows: dict[str, list[tuple[object, ...]]] = {
        "company_type": [
            (1, "distributors"),
            (2, "production companies"),
        ],
        "company_name": [
            (1, "Example Pictures", "[us]", 101, "E251", "P236", "m1"),
            (2, "Nippon Animation", "[jp]", 102, "N155", "A553", "m2"),
            (3, "Euro Film GmbH", "[de]", 103, "E614", "F452", "m3"),
        ],
        "info_type": [
            (1, "top 250 rank"),
            (2, "rating"),
            (3, "genres"),
            (4, "countries"),
            (5, "release dates"),
            (6, "votes"),
            (7, "budget"),
            (8, "trivia"),
            (9, "mini biography"),
            (10, "birth notes"),
        ],
        "kind_type": [
            (1, "movie"),
            (2, "tv series"),
            (3, "episode"),
            (4, "video movie"),
        ],
        "comp_cast_type": [
            (1, "cast"),
            (2, "crew"),
            (3, "complete"),
            (4, "complete+verified"),
        ],
        "link_type": [
            (1, "follows"),
            (2, "followed by"),
            (3, "sequel"),
            (4, "remake"),
            (5, "features"),
        ],
        "role_type": [
            (1, "actor"),
            (2, "actress"),
            (3, "director"),
            (4, "writer"),
            (5, "producer"),
        ],
        "keyword": [
            (1, "sequel", "S240"),
            (2, "murder", "M636"),
            (3, "superhero", "S166"),
            (4, "marvel-cinematic-universe", "M614"),
            (5, "character-name-in-title", "C623"),
            (6, "violence", "V452"),
        ],
        "title": [
            (1, "Shrek 2", None, 1, 2004, 1001, "S620", None, None, None, None, "t1"),
            (2, "The Dark Knight", None, 1, 2008, 1002, "D625", None, None, None, None, "t2"),
            (3, "Murder Mystery", None, 1, 1998, 1003, "M636", None, None, None, None, "t3"),
            (4, "Space Saga Episode", None, 3, 2010, 1004, "S120", 1, 1, 1, "2008-2012", "t4"),
        ],
        "aka_title": [
            (1, 1, "Shrek II", None, 1, 2004, "S620", None, None, None, "(working title)", "at1"),
            (2, 2, "Dark Knight", None, 1, 2008, "D625", None, None, None, "(USA)", "at2"),
        ],
        "name": [
            (1, "Downey, Robert", None, 201, "m", "D561", "R163", "D500", "n1"),
            (2, "Nolan, Christopher", None, 202, "m", "N452", "C623", "N450", "n2"),
            (3, "Smith, Angela", None, 203, "f", "S535", "A524", "S530", "n3"),
        ],
        "aka_name": [
            (1, 1, "Bob Downey", None, "D511", "B135", "D500", "an1"),
            (2, 3, "Angie Smith", None, "S535", "A522", "S530", "an2"),
        ],
        "char_name": [
            (1, "Iron Man", None, 301, "I655", "M500", "cn1"),
            (2, "Batman", None, 302, "B355", "B355", "cn2"),
            (3, "Detective Jones", None, 303, "D323", "J520", "cn3"),
        ],
        "cast_info": [
            (1, 1, 1, 1, "(voice)", 1, 1),
            (2, 2, 2, 2, "(writer)", 2, 4),
            (3, 3, 3, 3, "(uncredited)", 3, 2),
            (4, 1, 2, 1, "(as Robert Downey)", 1, 1),
        ],
        "complete_cast": [
            (1, 1, 1, 4),
            (2, 2, 1, 3),
            (3, 3, 2, 4),
        ],
        "movie_companies": [
            (1, 1, 1, 2, "(co-production) (USA)"),
            (2, 2, 1, 2, "(presents) (USA) (2008)"),
            (3, 3, 2, 1, "(Japan) (theatrical)"),
            (4, 4, 3, 2, "(co-production) (Germany)"),
        ],
        "movie_info": [
            (1, 1, 3, "Action", None),
            (2, 1, 4, "USA", None),
            (3, 2, 3, "Drama", None),
            (4, 2, 5, "USA:2008", None),
            (5, 3, 3, "Horror", None),
            (6, 3, 4, "Japan", None),
        ],
        "movie_info_idx": [
            (1, 1, 1, "50", None),
            (2, 1, 2, "7.8", None),
            (3, 2, 1, "4", None),
            (4, 2, 2, "9.0", None),
            (5, 2, 6, "250000", None),
            (6, 3, 2, "6.5", None),
        ],
        "movie_keyword": [
            (1, 1, 1),
            (2, 2, 3),
            (3, 2, 4),
            (4, 3, 2),
            (5, 4, 5),
        ],
        "movie_link": [
            (1, 1, 2, 3),
            (2, 2, 3, 1),
            (3, 3, 4, 2),
        ],
        "person_info": [
            (1, 1, 8, "Known for superhero films", None),
            (2, 2, 9, "Director born in London", None),
            (3, 3, 10, "Born in New York", None),
        ],
    }
    return rows[table]


def smoke_select_sql(table: str) -> str:
    """Build a standard SQL SELECT query yielding typed synthetic rows for `table`."""
    cols = JOB_TABLES[table]
    rows = smoke_rows_for_table(table)
    selects = []
    for row in rows:
        exprs = [
            f"{_sql_literal(val, col_type)} AS {col_name}"
            for val, (col_name, col_type) in zip(row, cols)
        ]
        selects.append("SELECT " + ", ".join(exprs))
    return " UNION ALL ".join(selects)
