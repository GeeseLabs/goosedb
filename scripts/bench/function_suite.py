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

"""Print a query-suite manifest for the cached fact table from cargo x bench."""

import argparse
import json
from pathlib import Path


QUERIES = {
    "plain_scan": "SELECT SUM(LENGTH(merchant_key)) FROM events",
    "any_value": "SELECT ANY_VALUE(merchant_key) IS NOT NULL FROM events",
    "string_agg": "SELECT LENGTH(STRING_AGG(merchant_key, ',')) FROM events",
    "array_agg": "SELECT ARRAY_LENGTH(ARRAY_AGG(merchant_key)) FROM events",
    "arg_max": "SELECT ARG_MAX(merchant_key, price) IS NOT NULL FROM events",
    "arg_grouped": "SELECT region_code, ARG_MAX(merchant_key, event_id) FROM events GROUP BY region_code ORDER BY 1",
    "arg_ordered": "SELECT ARG_MAX(merchant_key, event_id) FROM events",
    "arg_text": "SELECT ARG_MIN(merchant_key, merchant_key) FROM events",
    "arg_nullable": "SELECT ARG_MIN(CASE WHEN qty > 2 THEN merchant_key END, CASE WHEN qty < 5 THEN price END) IS NOT NULL FROM events",
    "arg_min": "SELECT ARG_MIN(merchant_key, price) IS NOT NULL FROM events",
    "bools_full": "SELECT BOOL_AND(qty >= 0), BOOL_OR(qty < 0) FROM events",
    "bools_filtered": "SELECT BOOL_OR(qty > 3) FILTER (WHERE price > 0) FROM events",
    "bools_grouped": "SELECT region_code, BOOL_AND(qty > 2), BOOL_OR(qty > 2) FROM events GROUP BY region_code ORDER BY 1",
    "bools": "SELECT BOOL_AND(qty > 2), BOOL_OR(qty > 2) FROM events",
    "lag": "SELECT SUM(LENGTH(v)) FROM (SELECT LAG(merchant_key, 1) OVER (ORDER BY event_id) AS v FROM events) t",
    "lag_default": "SELECT SUM(LENGTH(v)) FROM (SELECT LAG(merchant_key, 1, 'unknown') OVER (ORDER BY event_id) AS v FROM events) t",
    "lead_default": "SELECT SUM(LENGTH(v)) FROM (SELECT LEAD(merchant_key, 1, 'unknown') OVER (ORDER BY event_id) AS v FROM events) t",
    "group_strings": "SELECT SUM(LENGTH(v)) FROM (SELECT sku_id, STRING_AGG(merchant_key, ',') AS v FROM events GROUP BY sku_id) t",
    "mask_strings": "SELECT LENGTH(STRING_AGG(merchant_key, ',') FILTER (WHERE qty > 2)) FROM events",
    "numeric": "SELECT SUM(FLOOR(price)), SUM(LN(price)), SUM(SQRT(price)) FROM events",
    "date_add": "SELECT MAX(DATE_ADD('day', 7, event_date)) FROM events",
    "text": "SELECT SUM(LENGTH(REVERSE(merchant_key))), SUM(LENGTH(LEFT(merchant_key, 4))) FROM events",
    "right_text": "SELECT SUM(LENGTH(RIGHT(merchant_key, 4))) FROM events",
    "case_nested": "SELECT SUM(LENGTH(LOWER(UPPER(region_code)))) FROM events",
    "case_mixed": "SELECT SUM(LENGTH(UPPER(CONCAT(merchant_key, '请求')))) FROM events",
    "case_group": "SELECT UPPER(region_code), COUNT(*) FROM events GROUP BY UPPER(region_code) ORDER BY 1",
    "like_prefix": "SELECT COUNT(*) FROM events WHERE region_code LIKE 'AP%'",
    "like_ordered": "SELECT COUNT(*) FROM events WHERE merchant_key LIKE '%ant%ner%0%'",
    "strpos": "SELECT SUM(STRPOS(merchant_key, 'partner')) FROM events",
    "strpos_miss": "SELECT SUM(STRPOS(merchant_key, 'partner0')) FROM events",
    "replace": "SELECT SUM(LENGTH(REPLACE(merchant_key, 'partner', 'merchant'))) FROM events",
    "replace_miss": "SELECT SUM(LENGTH(REPLACE(merchant_key, 'never', 'hit'))) FROM events",
    "replace_multi": "SELECT SUM(LENGTH(REPLACE(merchant_key, '_', ':'))) FROM events",
    "filtered_replace": "SELECT SUM(LENGTH(REPLACE(region_code, 'A', 'aa'))) FROM events WHERE qty > 2",
    "split_field": "SELECT SUM(LENGTH(SPLIT_PART(merchant_key, '_', 3))) FROM events",
    "to_json": "SELECT SUM(LENGTH(TO_JSON(payload))) FROM events",
    "json_field": "SELECT SUM(LENGTH(CAST(JSON_EXTRACT(payload, '$.cat') AS VARCHAR))) FROM events",
    "json_nested": "SELECT SUM(LENGTH(CAST(JSON_EXTRACT(payload, '$.tags[0]') AS VARCHAR))) FROM events",
    "json_roundtrip": "SELECT SUM(LENGTH(TO_JSON(PARSE_JSON(TO_JSON(payload))))) FROM events",
    "regex_groups": "SELECT SUM(LENGTH(REGEXP_REPLACE(merchant_key, '([a-z]+)_', '$1:', 'g'))) FROM events",
    "varying_right": "SELECT SUM(LENGTH(RIGHT(region_code, qty))) FROM events",
    "varying_arg": "SELECT SUM(LENGTH(LEFT(region_code, qty))) FROM events",
}

# Every result compares exactly across warmup, iterations and baselines, except these float
# columns: parallel drivers add positive LN and SQRT terms (price lies in [10, 499.9]) in an
# arbitrary order, and two orders of n same-signed terms differ by at most 2(n-1)*2^-53 of the
# sum, below 1e-9 up to 4.5 million rows. SUM(FLOOR(price)) adds integers and stays exact.
FLOAT_TOLERANCES = {
    "numeric": {
        "columns": [1, 2],
        "relative": 1e-9,
        "justification": "parallel drivers add positive LN and SQRT terms in arbitrary order",
    },
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data_dir", type=Path, help="Dataset generated by cargo x bench --data-dir")
    args = parser.parse_args()
    data = args.data_dir.resolve()
    fact = data / "fact_events.parquet"
    manifest = json.loads((data / "manifest.json").read_text())
    size = fact.stat().st_size
    suite = {
        "dataset": f"functions-v{manifest['version']}-{manifest['seed']}-{manifest['rows']}",
        "memory_limit_bytes": 1 << 30,
        "input_rows": manifest["rows"],
        "input_bytes": size,
        "tables": {
            "events": {
                "format": "parquet",
                "files": [str(fact)],
                "file_sizes": {str(fact): size},
            }
        },
        "queries": QUERIES,
        "float_tolerances": FLOAT_TOLERANCES,
    }
    print(json.dumps(suite, indent=2))


if __name__ == "__main__":
    main()
