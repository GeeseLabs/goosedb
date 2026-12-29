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

mod unit {
    mod decoder_compiled_pred;
    mod decoder_converted;
    mod decoder_decimal;
    mod decoder_dictionary_bytes;
    mod decoder_filter;
    mod decoder_gather;
    mod decoder_page_cursor;
    mod decoder_rle_bitpack;
    mod decoder_validation;
    mod decoder_zero_value_pages;
    mod endpoints;
    mod filter;
    mod filter_predicate;
    mod filter_shifted;
    mod footer_limits;
    mod metadata;
    mod pruning_page_index;
    mod reader;
    mod variant;
    mod variant_binary;
    mod variant_nested_projection;
}
