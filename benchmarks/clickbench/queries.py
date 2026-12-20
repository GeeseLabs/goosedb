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

"""Official 43 ClickBench queries and canonical 105-column `hits` schema."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
DEFAULT_QUERIES_FILE = HERE / "queries.sql"

HARDWARE_TARGET = "c6a.4xlarge (16 vCPU AMD EPYC / 32 GiB RAM / gp3 EBS)"

# Canonical 105-column ClickBench `hits` schema (names match official queries.sql).
HITS_COLUMNS: list[tuple[str, str]] = [
    ("WatchID", "BIGINT"),
    ("JavaEnable", "SMALLINT"),
    ("Title", "VARCHAR"),
    ("GoodEvent", "SMALLINT"),
    ("EventTime", "TIMESTAMP"),
    ("EventDate", "DATE"),
    ("CounterID", "INTEGER"),
    ("ClientIP", "INTEGER"),
    ("RegionID", "INTEGER"),
    ("UserID", "BIGINT"),
    ("CounterClass", "SMALLINT"),
    ("OS", "SMALLINT"),
    ("UserAgent", "SMALLINT"),
    ("URL", "VARCHAR"),
    ("Referer", "VARCHAR"),
    ("IsRefresh", "SMALLINT"),
    ("RefererCategoryID", "SMALLINT"),
    ("RefererRegionID", "INTEGER"),
    ("URLCategoryID", "SMALLINT"),
    ("URLRegionID", "INTEGER"),
    ("ResolutionWidth", "SMALLINT"),
    ("ResolutionHeight", "SMALLINT"),
    ("ResolutionDepth", "SMALLINT"),
    ("FlashMajor", "SMALLINT"),
    ("FlashMinor", "SMALLINT"),
    ("FlashMinor2", "VARCHAR"),
    ("NetMajor", "SMALLINT"),
    ("NetMinor", "SMALLINT"),
    ("UserAgentMajor", "SMALLINT"),
    ("UserAgentMinor", "VARCHAR"),
    ("CookieEnable", "SMALLINT"),
    ("JavascriptEnable", "SMALLINT"),
    ("IsMobile", "SMALLINT"),
    ("MobilePhone", "SMALLINT"),
    ("MobilePhoneModel", "VARCHAR"),
    ("Params", "VARCHAR"),
    ("IPNetworkID", "INTEGER"),
    ("TraficSourceID", "SMALLINT"),
    ("SearchEngineID", "SMALLINT"),
    ("SearchPhrase", "VARCHAR"),
    ("AdvEngineID", "SMALLINT"),
    ("IsArtifical", "SMALLINT"),
    ("WindowClientWidth", "SMALLINT"),
    ("WindowClientHeight", "SMALLINT"),
    ("ClientTimeZone", "SMALLINT"),
    ("ClientEventTime", "TIMESTAMP"),
    ("SilverlightVersion1", "SMALLINT"),
    ("SilverlightVersion2", "SMALLINT"),
    ("SilverlightVersion3", "INTEGER"),
    ("SilverlightVersion4", "SMALLINT"),
    ("PageCharset", "VARCHAR"),
    ("CodeVersion", "INTEGER"),
    ("IsLink", "SMALLINT"),
    ("IsDownload", "SMALLINT"),
    ("IsNotBounce", "SMALLINT"),
    ("FUniqID", "BIGINT"),
    ("OriginalURL", "VARCHAR"),
    ("HID", "INTEGER"),
    ("IsOldCounter", "SMALLINT"),
    ("IsEvent", "SMALLINT"),
    ("IsParameter", "SMALLINT"),
    ("DontCountHits", "SMALLINT"),
    ("WithHash", "SMALLINT"),
    ("HitColor", "VARCHAR"),
    ("LocalEventTime", "TIMESTAMP"),
    ("Age", "SMALLINT"),
    ("Sex", "SMALLINT"),
    ("Income", "SMALLINT"),
    ("Interests", "SMALLINT"),
    ("Robotness", "SMALLINT"),
    ("RemoteIP", "INTEGER"),
    ("WindowName", "INTEGER"),
    ("OpenerName", "INTEGER"),
    ("HistoryLength", "SMALLINT"),
    ("BrowserLanguage", "VARCHAR"),
    ("BrowserCountry", "VARCHAR"),
    ("SocialNetwork", "VARCHAR"),
    ("SocialAction", "VARCHAR"),
    ("HTTPError", "SMALLINT"),
    ("SendTiming", "INTEGER"),
    ("DNSTiming", "INTEGER"),
    ("ConnectTiming", "INTEGER"),
    ("ResponseStartTiming", "INTEGER"),
    ("ResponseEndTiming", "INTEGER"),
    ("FetchTiming", "INTEGER"),
    ("SocialSourceNetworkID", "SMALLINT"),
    ("SocialSourcePage", "VARCHAR"),
    ("ParamPrice", "BIGINT"),
    ("ParamOrderID", "VARCHAR"),
    ("ParamCurrency", "VARCHAR"),
    ("ParamCurrencyID", "SMALLINT"),
    ("OpenstatServiceName", "VARCHAR"),
    ("OpenstatCampaignID", "VARCHAR"),
    ("OpenstatAdID", "VARCHAR"),
    ("OpenstatSourceID", "VARCHAR"),
    ("UTMSource", "VARCHAR"),
    ("UTMMedium", "VARCHAR"),
    ("UTMCampaign", "VARCHAR"),
    ("UTMContent", "VARCHAR"),
    ("UTMTerm", "VARCHAR"),
    ("FromTag", "VARCHAR"),
    ("HasGCLID", "SMALLINT"),
    ("RefererHash", "BIGINT"),
    ("URLHash", "BIGINT"),
    ("CLID", "INTEGER"),
]

# Q17 (0-indexed; 18th query) has `LIMIT 10` without `ORDER BY`, and Q24 orders by
# unprojected `EventTime` which can tie on equal timestamps.
NONDETERMINISTIC_QIDS = {"q17", "q24"}

# 0-based projection index of the primary ORDER BY sort key for queries where equal
# sort keys permit valid engine-specific tie-breaking.
# - Unbounded queries (e.g. Q07, no LIMIT) still require exact full-row multiset equality
#   across all columns, allowing only reordering within equal sort-key groups.
# - Bounded LIMIT/OFFSET queries require exact full-row multiset equality for every
#   strictly interior sort-key group and relax only rows sitting on the cutoff boundary.
# - Q42 groups by unique `DATE_TRUNC('minute', EventTime)` so exact full-row equality applies.
TIE_KEY_COLUMNS: dict[str, int] = {
    "q07": 1,
    "q08": 1,
    "q09": 2,
    "q10": 1,
    "q11": 2,
    "q12": 1,
    "q13": 1,
    "q14": 2,
    "q15": 1,
    "q16": 2,
    "q18": 3,
    "q21": 2,
    "q22": 3,
    "q23": 4,
    "q27": 1,
    "q28": 1,
    "q30": 2,
    "q31": 2,
    "q32": 2,
    "q33": 1,
    "q34": 2,
    "q35": 4,
    "q36": 1,
    "q37": 1,
    "q38": 1,
    "q39": 5,
    "q40": 2,
    "q41": 2,
}

_LIMIT_RE = re.compile(r"\bLIMIT\s+(\d+)\b", re.IGNORECASE)
_OFFSET_RE = re.compile(r"\bOFFSET\s+(\d+)\b", re.IGNORECASE)


@dataclass(frozen=True)
class ClickBenchQuery:
    """One official ClickBench query entry (0-indexed q00..q42)."""

    id: str
    index: int
    sql: str
    ordered: bool
    deterministic_result: bool
    tie_key_col: int | None = None
    limit: int | None = None
    has_offset: bool = False


def load_queries(path: Path = DEFAULT_QUERIES_FILE) -> list[ClickBenchQuery]:
    """Load the 43 official ClickBench SQL statements from `queries.sql`."""
    lines = [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("--")
    ]
    queries: list[ClickBenchQuery] = []
    for idx, sql in enumerate(lines):
        qid = f"q{idx:02d}"
        upper = sql.upper()
        has_order = "ORDER BY" in upper
        limit_match = _LIMIT_RE.search(sql)
        limit = int(limit_match.group(1)) if limit_match else None
        has_offset = bool(_OFFSET_RE.search(sql))
        queries.append(
            ClickBenchQuery(
                id=qid,
                index=idx,
                sql=sql,
                ordered=has_order and qid not in NONDETERMINISTIC_QIDS,
                deterministic_result=qid not in NONDETERMINISTIC_QIDS,
                tie_key_col=TIE_KEY_COLUMNS.get(qid),
                limit=limit,
                has_offset=has_offset,
            )
        )
    return queries


def smoke_hits_select_sql(rows: int = 200, shard_offset: int = 0) -> str:
    """Build deterministic SQL producing all 105 ClickBench columns covering all 43 query predicates."""
    start = shard_offset + 1
    end = shard_offset + rows
    overrides: dict[str, str] = {
        "WatchID": "CAST(1000000 + v AS BIGINT)",
        "JavaEnable": "CAST(1 AS SMALLINT)",
        "Title": (
            "CASE WHEN v % 4 = 0 THEN 'Google Analytics Guide ' || CAST(v % 7 AS VARCHAR) "
            "WHEN v % 3 = 0 THEN 'News ' || CAST(v % 5 AS VARCHAR) ELSE '' END"
        ),
        "GoodEvent": "CAST(1 AS SMALLINT)",
        "EventTime": (
            "CASE WHEN v % 4 = 0 THEN TIMESTAMP '2013-07-14 10:05:00' "
            "WHEN v % 4 = 1 THEN TIMESTAMP '2013-07-14 10:15:00' "
            "WHEN v % 4 = 2 THEN TIMESTAMP '2013-07-14 10:25:00' "
            "ELSE TIMESTAMP '2013-07-14 10:35:00' END"
        ),
        "EventDate": "DATE '2013-07-14'",
        "CounterID": "CASE WHEN v % 2 = 0 THEN 62 ELSE 100 + CAST(v % 10 AS INTEGER) END",
        "ClientIP": "CAST(100000 + (v % 37) AS INTEGER)",
        "RegionID": "CAST(v % 15 AS INTEGER)",
        "UserID": (
            "CASE WHEN v = 1 THEN CAST(435090932899640449 AS BIGINT) "
            "ELSE CAST(500000 + (v % 41) AS BIGINT) END"
        ),
        "URL": (
            "CASE WHEN v % 3 = 0 THEN 'https://www.google.com/search?q=' || CAST(v % 11 AS VARCHAR) "
            "WHEN v % 5 = 0 THEN 'https://example.org/page/' || CAST(v % 9 AS VARCHAR) "
            "ELSE 'https://news.example.net/item/' || CAST(v % 13 AS VARCHAR) END"
        ),
        "Referer": (
            "CASE WHEN v % 2 = 0 THEN 'https://www.example.com/ref/' || CAST(v % 7 AS VARCHAR) "
            "ELSE 'http://blog.example.org/post/' || CAST(v % 5 AS VARCHAR) END"
        ),
        "IsRefresh": "CAST(CASE WHEN v % 7 = 0 THEN 1 ELSE 0 END AS SMALLINT)",
        "ResolutionWidth": "CAST(1024 + (v % 4) * 256 AS SMALLINT)",
        "ResolutionHeight": "CAST(768 + (v % 3) * 128 AS SMALLINT)",
        "MobilePhone": "CAST(v % 5 AS SMALLINT)",
        "MobilePhoneModel": (
            "CASE WHEN v % 3 = 0 THEN 'model-' || CAST(v % 6 AS VARCHAR) ELSE '' END"
        ),
        "TraficSourceID": "CAST(CASE WHEN v % 2 = 0 THEN -1 ELSE 6 END AS SMALLINT)",
        "SearchEngineID": "CAST(v % 4 AS SMALLINT)",
        "SearchPhrase": (
            "CASE WHEN v % 2 = 0 THEN 'phrase-' || CAST(v % 17 AS VARCHAR) ELSE '' END"
        ),
        "AdvEngineID": "CAST(v % 3 AS SMALLINT)",
        "WindowClientWidth": "CAST(1280 + (v % 3) * 100 AS SMALLINT)",
        "WindowClientHeight": "CAST(720 + (v % 3) * 80 AS SMALLINT)",
        "ClientEventTime": "TIMESTAMP '2013-07-14 10:00:00'",
        "LocalEventTime": "TIMESTAMP '2013-07-14 10:00:00'",
        "IsLink": "CAST(CASE WHEN v % 3 = 0 THEN 1 ELSE 0 END AS SMALLINT)",
        "IsDownload": "CAST(0 AS SMALLINT)",
        "DontCountHits": "CAST(0 AS SMALLINT)",
        "HitColor": "'W'",
        "RefererHash": (
            "CASE WHEN v % 4 = 0 THEN CAST(3594120000172545465 AS BIGINT) "
            "ELSE CAST(v * 1000 AS BIGINT) END"
        ),
        "URLHash": (
            "CASE WHEN v % 4 = 0 THEN CAST(2868770270353813622 AS BIGINT) "
            "ELSE CAST(v * 2000 AS BIGINT) END"
        ),
    }

    projections: list[str] = []
    for col_name, col_type in HITS_COLUMNS:
        if col_name in overrides:
            expr = overrides[col_name]
        elif col_type == "VARCHAR":
            expr = "''"
        elif col_type == "TIMESTAMP":
            expr = "TIMESTAMP '2013-07-14 10:00:00'"
        elif col_type == "DATE":
            expr = "DATE '2013-07-14'"
        else:
            expr = f"CAST(0 AS {col_type})"
        projections.append(f"{expr} AS {col_name}")

    return f"SELECT {', '.join(projections)} FROM generate_series({start}, {end}) t(v)"
