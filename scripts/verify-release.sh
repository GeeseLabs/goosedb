#!/bin/sh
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

set -eu
build_dir=$(cd "$1" && pwd)
source_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cc=${CC:-cc}

version=$("$build_dir/goose" --version)
case "$version" in
    "goose "[0-9]*) printf '%s\n' "$version" ;;
    *) printf 'Unexpected version output: %s\n' "$version" >&2; exit 1 ;;
esac

case "$(uname -s)" in
    Darwin)
        shared="$build_dir/libgoose_dataframe.dylib"
        nm -gU "$shared" >"$scratch/raw-exports"
        awk '{print substr($NF, 2)}' "$scratch/raw-exports" >"$scratch/exports"
        otool -D "$shared" >"$scratch/install-name"
        grep -Fx '@rpath/libgoose_dataframe.dylib' "$scratch/install-name"
        set -- -framework Security -framework CoreFoundation -liconv
        ;;
    Linux)
        shared="$build_dir/libgoose_dataframe.so"
        nm -D --defined-only "$shared" >"$scratch/raw-exports"
        awk '{print $NF}' "$scratch/raw-exports" >"$scratch/exports"
        readelf -d "$shared" >"$scratch/soname"
        grep -F '(SONAME)' "$scratch/soname" | grep -F '[libgoose_dataframe.so]'
        set -- -lgcc_s -lutil -lrt -lpthread -lm -ldl
        ;;
    *)
        printf 'Unsupported release host\n' >&2
        exit 1
        ;;
esac

cat >"$scratch/expected" <<'EOF'
goose_abi_version
goose_db_close
goose_db_open
goose_last_error_json
goose_session_apply_workspace
goose_session_cancel
goose_session_close
goose_session_import_arrow_stream
goose_session_job_progress
goose_session_last_error
goose_session_last_error_json
goose_session_open
goose_session_progress
goose_session_query_arrow_stream
goose_session_query_arrow_stream_with_options
goose_version
EOF
LC_ALL=C sort "$scratch/exports" >"$scratch/sorted"
diff -u "$scratch/expected" "$scratch/sorted"

"$cc" -std=c11 -Wall -Wextra -Werror -I "$source_dir/../crates/goose-dataframe/include" \
    "$source_dir/goose-c-abi-smoke.c" "$shared" "-Wl,-rpath,$build_dir" -o "$scratch/shared"
"$scratch/shared" "$scratch/shared-a" "$scratch/shared-b"
"$cc" -std=c11 -Wall -Wextra -Werror -I "$source_dir/../crates/goose-dataframe/include" \
    "$source_dir/goose-c-abi-smoke.c" "$build_dir/libgoose_dataframe.a" "$@" -o "$scratch/static"
"$scratch/static" "$scratch/static-a" "$scratch/static-b"
printf 'Sixteen C exports verified. C11 shared and static binaries passed.\n'
