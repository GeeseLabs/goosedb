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

#include <assert.h>
#include <string.h>

#include "goose.h"

int main(int argc, char **argv) {
    assert(argc == 3 && strcmp(goose_version(), GOOSE_VERSION_STRING) == 0);
    GooseDbOptions database_options = {
        .struct_size = sizeof(GooseDbOptions), .scratch_dir = argv[1], .allow_local_paths = 1,
    };
    const char *diagnostic = "uncleared";
    GooseDatabase *a = goose_db_open(":memory:", &database_options, &diagnostic);
    assert(a && !diagnostic);
    database_options.scratch_dir = argv[2];
    GooseDatabase *b = goose_db_open(NULL, &database_options, &diagnostic);
    assert(b && !diagnostic);
    GooseSession *producer = goose_session_open(a, NULL, &diagnostic);
    GooseSessionOptions options = {
        .struct_size = sizeof(options), .num_threads = 1, .read_only = 1,
        .tenant_id = "embedded",
    };
    GooseSession *reader = goose_session_open(a, &options, &diagnostic);
    GooseSession *peer = goose_session_open(b, NULL, &diagnostic);
    assert(producer && reader && peer && !diagnostic);
    goose_db_close(a);
    goose_db_close(b);
    assert(goose_session_apply_workspace(producer, "[defaults]\ncatalog = \"sample.tpch\"\ntimezone = \"UTC\"\n") == 0);

    int64_t value = 42;
    struct ArrowSchema field = {.format = "l", .name = "answer"};
    struct ArrowSchema *fields[] = {&field};
    struct ArrowSchema params = {.format = "+s", .n_children = 1, .children = fields};
    const void *data[] = {NULL, &value};
    struct ArrowArray cell = {.length = 1, .n_buffers = 2, .buffers = data};
    struct ArrowArray *cells[] = {&cell};
    const void *validity[] = {NULL};
    struct ArrowArray row = {.length = 1, .n_buffers = 1, .buffers = validity, .n_children = 1, .children = cells};
    struct ArrowArrayStream stream = {0};
    assert(goose_session_query_arrow_stream(producer, "SELECT $answer AS n", &params, &row, &stream) == 0);
    assert(goose_session_import_arrow_stream(reader, "records", &stream) == 0 && !stream.release);
    GooseProgress progress = {.struct_size = sizeof(progress)};
    assert(goose_session_progress(producer, &progress) == 0 && progress.phase == 3);
    assert(goose_session_cancel(peer) == 0);
    goose_session_close(producer);
    goose_session_close(peer);

    struct ArrowSchema schema = {0};
    struct ArrowArray batch = {0};
    assert(goose_session_query_arrow_stream(reader, "SELECT n FROM records", NULL, NULL, &stream) == 0);
    assert(stream.get_schema(&stream, &schema) == 0);
    assert(strcmp(schema.format, "+s") == 0 && schema.n_children == 1);
    assert(strcmp(schema.children[0]->name, "n") == 0);
    assert(stream.get_next(&stream, &batch) == 0);
    assert(batch.length == 1 && batch.n_children == 1);
    const struct ArrowArray *column = batch.children[0];
    assert(column->length == 1 && column->n_buffers == 2);
    assert(((const int64_t *)column->buffers[1])[column->offset] == 42);
    batch.release(&batch);
    schema.release(&schema);
    stream.release(&stream);

    assert(goose_session_query_arrow_stream(reader, "CREATE TABLE rejected(n INT)", NULL, NULL, &stream) == -1);
    const char *error = goose_session_last_error(reader);
    assert(error != NULL && strstr(error, "Read-only") != NULL);
    goose_session_close(reader);
    return 0;
}
